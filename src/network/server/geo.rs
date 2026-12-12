//! The geo commands, as Redis' `geo.c` runs them.

use std::borrow::Cow;

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use resp::Value;

use crate::commands::GeoCommand;
use crate::data::ZAddRules;
use crate::fpconv::{d2string, fixed4};
use crate::geo::{encode, is_valid_coordinate};
use crate::network::args::{arg_str, float_arg, string2d, Args};
use crate::network::resp::{encode_bulk_bytes, encode_header};
use crate::types::RedisError;

use super::sorted_sets::zadd_only;
use super::{leading_options, Call, Response, Server, StoreCommands};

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
        let distance = self
            .store()
            .geodist(args.bulk(0)?, args.bulk(1)?, args.bulk(2)?)?;
        match distance {
            Some(d) => Ok(Value::Bulk(fixed4(d / meters_per_unit))),
            None => Ok(Value::Null),
        }
    }

    // GEOPOS key [member [member ...]]
    fn handle_geopos(&self, args: &[Bytes]) -> Result<Value> {
        let key = args.bulk(0)?;
        let members = args.bulks_from(1)?;
        let positions = self.store().geopos(key, &members)?;

        let result = positions
            .into_iter()
            .map(|pos| match pos {
                Some((lat, lon)) => {
                    Value::Array(vec![Value::Bulk(d2string(lon)), Value::Bulk(d2string(lat))])
                }
                None => Value::NullArray,
            })
            .collect();

        Ok(Value::Array(result))
    }

    // GEOSEARCH key <FROMLONLAT longitude latitude> <BYRADIUS radius <M | KM |FT | MI>>
    //
    // As Redis' `georadiusGeneric`: the key is looked up and its type
    // checked first, then the options are read in any order, even for a
    // missing key.
    fn handle_geosearch(&self, name: &[u8], args: &[Bytes]) -> Result<Value> {
        args.min_len(6)?;
        let key = args.bulk(0)?;
        let results = self
            .store()
            .geosearch(key, || geosearch_query(name, &args[1..]))?;
        Ok(Value::Array(results.into_iter().map(Value::Bulk).collect()))
    }
}

/// GEOSEARCH's center and radius in meters, `(longitude, latitude,
/// radius)`, from its options, read as Redis' `georadiusGeneric` reads
/// them. `name` is the command's name as sent, for the errors that name
/// it.
fn geosearch_query(name: &[u8], options: &[Bytes]) -> Result<(f64, f64, f64)> {
    let mut center = None;
    let mut radius = None;
    let mut i = 0;
    while i < options.len() {
        let remaining = options.len() - i;
        let word = options[i].to_ascii_lowercase();
        match word.as_slice() {
            b"fromlonlat" if remaining > 2 => {
                // As Redis' `extractLongLatOrReply`.
                let longitude = float_arg(&options[i + 1])?;
                let latitude = float_arg(&options[i + 2])?;
                if !is_valid_coordinate(latitude, longitude) {
                    bail!(RedisError::InvalidCoordinates(longitude, latitude))
                }
                center = Some((longitude, latitude));
                i += 3;
            }
            b"byradius" if remaining > 2 => {
                // As Redis' `extractDistanceOrReply`.
                let distance =
                    string2d(&options[i + 1]).ok_or_else(|| anyhow!("ERR need numeric radius"))?;
                if distance < 0.0 {
                    bail!("ERR radius cannot be negative");
                }
                radius = Some(distance * unit_in_meters(&options[i + 2])?);
                i += 3;
            }
            // GEOSEARCH's other options, which this server does not run
            // yet: refused where Redis would take them, so that a word
            // Redis would not take is still a syntax error.
            b"withdist" | b"withhash" | b"withcoord" | b"any" | b"asc" | b"desc" => {
                bail!(RedisError::InvalidArgument)
            }
            b"count" if remaining > 1 => bail!(RedisError::InvalidArgument),
            b"frommember" if remaining > 1 && center.is_none() => {
                bail!(RedisError::InvalidArgument)
            }
            b"bybox" if remaining > 3 && radius.is_none() => bail!(RedisError::InvalidArgument),
            _ => bail!(RedisError::SyntaxError),
        }
    }
    let name = String::from_utf8_lossy(name);
    let Some((longitude, latitude)) = center else {
        bail!("ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {name}");
    };
    let Some(radius) = radius else {
        bail!("ERR exactly one of BYRADIUS and BYBOX can be specified for {name}");
    };
    Ok((longitude, latitude, radius))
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
        let key = args.bulk(0)?;
        let ([nx, xx, ch], first) = leading_options(args, 1, ["nx", "xx", "ch"]);
        let triples = &args[first..];
        if triples.is_empty() || !triples.len().is_multiple_of(3) || (nx && xx) {
            bail!(RedisError::SyntaxError)
        }

        // Every coordinate before any member, as Redis reads the
        // coordinates before it looks at the members.
        let mut codes = Vec::with_capacity(triples.len() / 3);
        for chunk in triples.chunks(3) {
            let longitude = float_arg(&chunk[0])?;
            let latitude = float_arg(&chunk[1])?;
            if !is_valid_coordinate(latitude, longitude) {
                bail!(RedisError::InvalidCoordinates(longitude, latitude))
            }
            codes.push(encode(latitude, longitude));
        }
        let hashes = codes
            .into_iter()
            .zip(triples.chunks(3))
            .map(|(hash, chunk)| Ok((hash, arg_str(&chunk[2])?)))
            .collect::<Result<Vec<_>>>()?;
        let entries: Vec<_> = hashes
            .iter()
            .map(|&(hash, member)| (hash as f64, member))
            .collect();

        let rules = ZAddRules {
            only: zadd_only(nx, xx),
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
            encode_header(b'*', 1 + first + 2 * hashes.len(), &mut frame);
            encode_bulk_bytes(b"zadd", &mut frame);
            for arg in &args[..first] {
                encode_bulk_bytes(arg, &mut frame);
            }
            let mut digits = itoa::Buffer::new();
            for &(hash, member) in &hashes {
                encode_bulk_bytes(digits.format(hash).as_bytes(), &mut frame);
                encode_bulk_bytes(member.as_bytes(), &mut frame);
            }
            frame
        });
        Ok((reply, frame))
    }
}

impl<T: StoreCommands + ?Sized> GeoWrites for T {}

/// The meters in a distance unit, named case-insensitively, with Redis'
/// factors.
fn unit_in_meters(unit: &[u8]) -> Result<f64> {
    Ok(match unit.to_ascii_lowercase().as_slice() {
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
        _ => return Ok(false),
    }
    Ok(true)
}
