//! The geo commands, as Redis' `geo.c` runs them.
//!
//! Parts are ported from Redis' `geo.c`:
//! Copyright (c) 2014 Matt Stancliff, Redis Ltd.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

use std::borrow::Cow;

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;

use crate::commands::GeoCommand;
use crate::data::{self, GeoPoint, SortedSetRecord, ZAddRules};
use crate::fpconv;
use crate::geo::{self, Extent, Shape};
use crate::network::args::{self, Args};
use crate::network::resp::{self, Value};
use crate::network::server;
use crate::types::RedisError;

use super::sorted_sets;
use super::{Call, Response, Server, StoreCommands};

impl Server {
    /// Run a command of Redis' `geo` group.
    pub(super) fn geo_command(
        &mut self,
        command: GeoCommand,
        call: &mut Call<'_>,
    ) -> Result<Response> {
        let args = call.args;
        Ok(match command {
            GeoCommand::GeoAdd => {
                let (reply, frame) = self.handle_geoadd(args, false)?;
                call.propagate = frame.map(Cow::Owned);
                reply.into()
            }
            GeoCommand::GeoDist => self.handle_geodist(args)?.into(),
            GeoCommand::GeoPos => self.handle_geopos(args)?.into(),
            GeoCommand::GeoSearch => self.handle_geosearch(call.request.name(), args)?.into(),
            GeoCommand::GeoSearchStore => {
                let (reply, dirty) = self.handle_geosearchstore(call.request.name(), args)?;
                // Only a store that changed something is replayed.
                if !dirty {
                    call.propagate = None;
                }
                reply.into()
            }
        })
    }

    // GEODIST key member1 member2 [M | KM | FT | MI]
    fn handle_geodist(&self, args: &[Bytes]) -> Result<Value> {
        args.min_len(3)?;
        // As in Redis, the unit is checked before the key is looked up.
        let meters_per_unit = match &args[3..] {
            [] => 1.0,
            [unit] => unit_in_meters(unit)?,
            _ => bail!(RedisError::SyntaxError),
        };
        let distance = self.store().geodist(args.key(0)?, &args[1], &args[2])?;
        match distance {
            Some(d) => Ok(Value::Bulk(fpconv::fixed4(d / meters_per_unit))),
            None => Ok(Value::Null),
        }
    }

    // GEOPOS key [member [member ...]]
    fn handle_geopos(&self, args: &[Bytes]) -> Result<Value> {
        let key = args.key(0)?;
        let members: Vec<&[u8]> = args[1..].iter().map(|member| &member[..]).collect();
        let positions = self.store().geopos(key, &members)?;

        let result = positions
            .into_iter()
            .map(|pos| match pos {
                Some((lat, lon)) => Value::Array(vec![
                    Value::Double(fpconv::d2string(lon)),
                    Value::Double(fpconv::d2string(lat)),
                ]),
                None => Value::NullArray,
            })
            .collect();

        Ok(Value::Array(result))
    }

    // GEOSEARCH key <FROMMEMBER member | FROMLONLAT longitude latitude>
    //   <BYRADIUS radius <M | KM | FT | MI> | BYBOX width height <M | KM | FT | MI>>
    //   [ASC | DESC] [COUNT count [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]
    //
    // As Redis' `georadiusGeneric`: the key is looked up and its type
    // checked first, then the options are read in any order, even for a
    // missing key.
    fn handle_geosearch(&self, name: &[u8], args: &[Bytes]) -> Result<Value> {
        args.min_len(6)?;
        let set = self.store().geo_set(args.key(0)?)?;
        let search = GeoSearch::parse(name, &args[1..], set.as_deref(), false)?;
        let Some(set) = set else {
            return Ok(Value::Array(Vec::new()));
        };
        let points = search.run(&set);
        drop(set);
        let conversion = search.conversion();
        let options = [search.withdist, search.withhash, search.withcoord]
            .into_iter()
            .filter(|&on| on)
            .count();
        let reply = points.into_iter().map(|point| {
            let member = Value::BufBulk(point.member.to_vec());
            if options == 0 {
                return member;
            }
            let mut fields = Vec::with_capacity(options + 1);
            fields.push(member);
            if search.withdist {
                fields.push(Value::Bulk(fpconv::fixed4(point.distance / conversion)));
            }
            if search.withhash {
                // As Redis' `addReplyLongLong` of the score.
                #[allow(clippy::cast_possible_truncation)]
                fields.push(Value::Integer(point.score as i64));
            }
            if search.withcoord {
                fields.push(Value::Array(vec![
                    Value::Bulk(fpconv::d2string(point.longitude)),
                    Value::Bulk(fpconv::d2string(point.latitude)),
                ]));
            }
            Value::Array(fields)
        });
        Ok(Value::Array(reply.collect()))
    }
}

/// How GEOSEARCH orders what it finds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sort {
    None,
    Asc,
    Desc,
}

/// GEOSEARCH's and GEOSEARCHSTORE's options, as Redis' `georadiusGeneric`
/// reads them.
#[allow(clippy::struct_excessive_bools)]
struct GeoSearch {
    /// Where to look: `None` only for a `FROMMEMBER` of a missing key.
    shape: Option<Shape>,
    withdist: bool,
    withhash: bool,
    withcoord: bool,
    /// Stop once `count` are found, rather than find all and keep the
    /// nearest.
    any: bool,
    /// The most to return, or 0 for all.
    count: usize,
    sort: Sort,
    /// For GEOSEARCHSTORE, store the distances rather than the geohashes.
    storedist: bool,
}

impl GeoSearch {
    /// Read `options`, the arguments after the key, in any order, as Redis
    /// does: `set` is the sorted set at the key, if any, for `FROMMEMBER`;
    /// `store` is for GEOSEARCHSTORE. `name` is the command's name as
    /// sent, for the errors that name it.
    fn parse(
        name: &[u8],
        options: &[Bytes],
        set: Option<&SortedSetRecord>,
        store: bool,
    ) -> Result<Self> {
        let mut search = GeoSearch {
            shape: None,
            withdist: false,
            withhash: false,
            withcoord: false,
            any: false,
            count: 0,
            sort: Sort::None,
            storedist: false,
        };
        let mut center = None;
        let mut extent = None;
        let (mut frommember, mut fromloc) = (false, false);
        let mut i = 0;
        while i < options.len() {
            let remaining = options.len() - i;
            // As Redis' `strcasecmp`, up to a NUL byte.
            let word = data::bytes_until_nul(&options[i]).to_ascii_lowercase();
            match word.as_slice() {
                b"withdist" => search.withdist = true,
                b"withhash" => search.withhash = true,
                b"withcoord" => search.withcoord = true,
                b"any" => search.any = true,
                b"asc" => search.sort = Sort::Asc,
                b"desc" => search.sort = Sort::Desc,
                b"count" if remaining > 1 => {
                    let count = args::integer_arg(&options[i + 1])?;
                    if count <= 0 {
                        bail!("ERR COUNT must be > 0");
                    }
                    search.count = usize::try_from(count).unwrap_or(usize::MAX);
                    i += 1;
                }
                b"storedist" if store => search.storedist = true,
                b"frommember" if remaining > 1 && !fromloc => {
                    // A missing key has no members, but its other options
                    // are still read.
                    if let Some(set) = set {
                        let hash = set
                            .score(&options[i + 1])
                            .ok_or_else(|| anyhow!("ERR could not decode requested zset member"))?;
                        let (latitude, longitude) = geo::decode_score(hash);
                        center = Some((longitude, latitude));
                    }
                    frommember = true;
                    i += 1;
                }
                b"fromlonlat" if remaining > 2 && !frommember => {
                    // As Redis' `extractLongLatOrReply`.
                    let longitude = args::float_arg(&options[i + 1])?;
                    let latitude = args::float_arg(&options[i + 2])?;
                    if !geo::is_valid_coordinate(latitude, longitude) {
                        bail!(RedisError::InvalidCoordinates(longitude, latitude))
                    }
                    center = Some((longitude, latitude));
                    fromloc = true;
                    i += 2;
                }
                b"byradius"
                    if remaining > 2 && !matches!(extent, Some((Extent::Box { .. }, _))) =>
                {
                    extent = Some(radius_extent(&options[i + 1..=i + 2])?);
                    i += 2;
                }
                b"bybox" if remaining > 3 && !matches!(extent, Some((Extent::Radius(_), _))) => {
                    extent = Some(box_extent(&options[i + 1..=i + 3])?);
                    i += 3;
                }
                _ => bail!(RedisError::SyntaxError),
            }
            i += 1;
        }
        if store && (search.withdist || search.withhash || search.withcoord) {
            bail!(
                "ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options"
            );
        }
        let name = String::from_utf8_lossy(name);
        if !(frommember || fromloc) {
            bail!("ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {name}");
        }
        let Some((extent, conversion)) = extent else {
            bail!("ERR exactly one of BYRADIUS and BYBOX can be specified for {name}");
        };
        if search.any && search.count == 0 {
            bail!("ERR the ANY argument requires COUNT argument");
        }
        search.shape = center.map(|(longitude, latitude)| Shape {
            longitude,
            latitude,
            extent,
            conversion,
        });
        // COUNT keeps the nearest, unless with ANY, which keeps the first
        // found.
        if search.count != 0 && search.sort == Sort::None && !search.any {
            search.sort = Sort::Asc;
        }
        Ok(search)
    }

    /// The meters in the unit of the search.
    fn conversion(&self) -> f64 {
        self.shape.as_ref().map_or(1.0, |shape| shape.conversion)
    }

    /// The members of `set` the search finds, sorted and counted as Redis
    /// does, with their distances in meters.
    fn run(&self, set: &SortedSetRecord) -> Vec<GeoPoint> {
        let Some(shape) = &self.shape else {
            return Vec::new();
        };
        let mut points = set.geo_search(shape, if self.any { self.count } else { 0 });
        let keep = if self.count == 0 {
            points.len()
        } else {
            points.len().min(self.count)
        };
        match self.sort {
            Sort::None => {}
            Sort::Asc => geo::sort_first(&mut points, keep, |a, b| {
                geo::compare_asc(a.distance, b.distance)
            }),
            Sort::Desc => geo::sort_first(&mut points, keep, |a, b| {
                -geo::compare_asc(a.distance, b.distance)
            }),
        }
        points.truncate(keep);
        points
    }
}

/// The geo writes `Server`, `Follower` and the AOF load share.
trait GeoWrites: StoreCommands {
    // GEOADD key [NX | XX] [CH] longitude latitude member [longitude latitude member ...]
    //
    // The reply, and what to propagate: as Redis, the `ZADD` that GEOADD
    // turns into, if it changed the set. `obey` is for a command from the
    // leader or the AOF, which is not propagated again.
    #[allow(clippy::cast_precision_loss)]
    fn handle_geoadd(&self, args: &[Bytes], obey: bool) -> Result<(Value, Option<Vec<u8>>)> {
        let key = args.key(0)?;
        let ([nx, xx, ch], first) = server::leading_options(args, 1, ["nx", "xx", "ch"]);
        let triples = &args[first..];
        if triples.is_empty() || !triples.len().is_multiple_of(3) || (nx && xx) {
            bail!(RedisError::SyntaxError)
        }

        // A member may be any bytes, as in Redis.
        let mut hashes = Vec::with_capacity(triples.len() / 3);
        for chunk in triples.chunks(3) {
            let longitude = args::float_arg(&chunk[0])?;
            let latitude = args::float_arg(&chunk[1])?;
            if !geo::is_valid_coordinate(latitude, longitude) {
                bail!(RedisError::InvalidCoordinates(longitude, latitude))
            }
            hashes.push((geo::encode(latitude, longitude), &chunk[2][..]));
        }
        let entries: Vec<_> = hashes
            .iter()
            .map(|&(hash, member)| (hash as f64, member))
            .collect();

        let rules = ZAddRules {
            only: sorted_sets::zadd_only(nx, xx),
            ..ZAddRules::default()
        };
        let done = self.store().zadd_with(key, &entries, rules)?;
        let reply = Value::Integer(if ch {
            done.added + done.updated
        } else {
            done.added
        });
        let frame = (done.added + done.updated > 0 && !obey).then(|| {
            // `zadd key [options] hash member ...`, in lower case as Redis
            // writes it, with the options as received.
            // Written straight from the request's bytes, without copies.
            let size = 16
                + args[..first]
                    .iter()
                    .map(|arg| arg.len() + 16)
                    .sum::<usize>()
                + hashes.iter().map(|(_, m)| m.len() + 48).sum::<usize>();
            let mut frame = Vec::with_capacity(size);
            resp::encode_header(b'*', 1 + first + 2 * hashes.len(), &mut frame);
            resp::encode_bulk_bytes(b"zadd", &mut frame);
            for arg in &args[..first] {
                resp::encode_bulk_bytes(arg, &mut frame);
            }
            let mut digits = itoa::Buffer::new();
            for &(hash, member) in &hashes {
                resp::encode_bulk_bytes(digits.format(hash).as_bytes(), &mut frame);
                resp::encode_bulk_bytes(member, &mut frame);
            }
            frame
        });
        Ok((reply, frame))
    }
}

impl<T: StoreCommands + ?Sized> GeoWrites for T {}

/// GEOSEARCHSTORE, which `Server`, `Follower` and the AOF load share.
trait GeoSearchStore: StoreCommands {
    // GEOSEARCHSTORE destination source <FROMMEMBER member | FROMLONLAT longitude latitude>
    //   <BYRADIUS radius <M | KM | FT | MI> | BYBOX width height <M | KM | FT | MI>>
    //   [ASC | DESC] [COUNT count [ANY]] [STOREDIST]
    //
    // The reply, and whether the store changed: as Redis, the results
    // replace the destination, which is deleted if there are none.
    fn handle_geosearchstore(&self, name: &[u8], args: &[Bytes]) -> Result<(Value, bool)> {
        args.min_len(7)?;
        let destination = args.key(0)?;
        let set = self.store().geo_set(args.key(1)?)?;
        let search = GeoSearch::parse(name, &args[2..], set.as_deref(), true)?;
        let points = set.map_or_else(Vec::new, |set| search.run(&set));
        let conversion = search.conversion();
        let members: Vec<(&[u8], f64)> = points
            .iter()
            .map(|point| {
                let score = if search.storedist {
                    point.distance / conversion
                } else {
                    point.score
                };
                (&point.member[..], score)
            })
            .collect();
        let dirty = self.store().geo_store(destination, &members);
        let stored = i64::try_from(members.len()).unwrap_or(i64::MAX);
        Ok((Value::Integer(stored), dirty))
    }
}

impl<T: StoreCommands + ?Sized> GeoSearchStore for T {}

/// `BYRADIUS`'s `radius unit`, as Redis' `extractDistanceOrReply` reads
/// them: the shape and the meters in its unit.
fn radius_extent(args: &[Bytes]) -> Result<(Extent, f64)> {
    let radius = args::string2d(&args[0]).ok_or_else(|| anyhow!("ERR need numeric radius"))?;
    if radius < 0.0 {
        bail!("ERR radius cannot be negative");
    }
    Ok((Extent::Radius(radius), unit_in_meters(&args[1])?))
}

/// `BYBOX`'s `width height unit`, as Redis' `extractBoxOrReply` reads
/// them: the shape and the meters in its unit.
fn box_extent(args: &[Bytes]) -> Result<(Extent, f64)> {
    let width = args::string2d(&args[0]).ok_or_else(|| anyhow!("ERR need numeric width"))?;
    let height = args::string2d(&args[1]).ok_or_else(|| anyhow!("ERR need numeric height"))?;
    if height < 0.0 || width < 0.0 {
        bail!("ERR height or width cannot be negative");
    }
    Ok((Extent::Box { width, height }, unit_in_meters(&args[2])?))
}

/// The meters in a distance unit, named case-insensitively, with Redis'
/// factors.
fn unit_in_meters(unit: &[u8]) -> Result<f64> {
    // As Redis' `strcasecmp`, up to a NUL byte.
    let unit = data::bytes_until_nul(unit).to_ascii_lowercase();
    Ok(match unit.as_slice() {
        b"m" => 1.0,
        b"km" => 1000.0,
        b"ft" => 0.3048,
        b"mi" => 1609.34,
        _ => bail!(RedisError::UnsupportedUnit),
    })
}

/// Apply a write of Redis' `geo` group from the AOF or the leader:
/// `false` for a command of the group that is not a write.
pub(super) fn replay<S: StoreCommands + ?Sized>(
    store: &S,
    command: GeoCommand,
    args: &[Bytes],
) -> Result<bool> {
    match command {
        GeoCommand::GeoAdd => {
            store.handle_geoadd(args, true)?;
        }
        GeoCommand::GeoSearchStore => {
            store.handle_geosearchstore(b"geosearchstore", args)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}
