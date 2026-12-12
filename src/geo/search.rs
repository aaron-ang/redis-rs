//! The geohash boxes a radius search scans, as Redis' `geohash_helper.c`
//! and `geohash.c` find them, and in the order `membersOfAllNeighbors`
//! scans them, which is the order of GEOSEARCH's reply.

use super::geocode::{
    area, deg_rad, encode_step, Area, DEG_TO_RAD, EARTH_RADIUS_IN_METERS, GEO_STEP_MAX,
};

/// A geohash of `step` bits per coordinate, as Redis' `GeoHashBits`. Both
/// zero is a box that is not scanned, as `GZERO` leaves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GeoHash {
    bits: u64,
    step: u8,
}

impl GeoHash {
    const ZERO: GeoHash = GeoHash { bits: 0, step: 0 };

    /// The geohash beside this one, `dx` cells east and `dy` north, as
    /// Redis' `geohash_move_x` and `geohash_move_y` find it: wrapping
    /// around at the edges.
    fn moved(self, dx: i8, dy: i8) -> GeoHash {
        let shift = 64 - u32::from(self.step) * 2;
        // Longitude is in the odd bits, latitude in the even ones.
        let mut x = self.bits & 0xaaaa_aaaa_aaaa_aaaa;
        let mut y = self.bits & 0x5555_5555_5555_5555;
        let step_along = |v: u64, d: i8, low: u64, mask: u64| -> u64 {
            let moved = match d {
                0 => return v,
                1.. => v.wrapping_add(low.wrapping_add(1)),
                _ => (v | low).wrapping_sub(low.wrapping_add(1)),
            };
            moved & mask
        };
        x = step_along(
            x,
            dx,
            0x5555_5555_5555_5555 >> shift,
            0xaaaa_aaaa_aaaa_aaaa >> shift,
        );
        y = step_along(
            y,
            dy,
            0xaaaa_aaaa_aaaa_aaaa >> shift,
            0x5555_5555_5555_5555 >> shift,
        );
        GeoHash {
            bits: x | y,
            step: self.step,
        }
    }

    /// The scores of the sorted-set members in this box, `min..max`, as
    /// Redis' `scoresOfGeoHashBox` finds them.
    #[allow(clippy::cast_precision_loss, reason = "at most 2^52, exact")]
    fn scores(self) -> (f64, f64) {
        let shift = 52 - u32::from(self.step) * 2;
        (
            (self.bits << shift) as f64,
            (self.bits.wrapping_add(1) << shift) as f64,
        )
    }

    fn area(self) -> Area {
        area(self.bits, self.step)
    }
}

/// The step of the boxes for a search of `range_meters` at `latitude`, as
/// Redis' `geohashEstimateStepsByRadius` estimates it.
fn estimate_steps(mut range_meters: f64, latitude: f64) -> u8 {
    const MERCATOR_MAX: f64 = 20_037_726.37;
    if range_meters == 0.0 {
        return GEO_STEP_MAX;
    }
    let mut step: i32 = 1;
    while range_meters < MERCATOR_MAX {
        range_meters *= 2.0;
        step += 1;
    }
    step -= 2;
    if !(-66.0..=66.0).contains(&latitude) {
        step -= 1;
        if !(-80.0..=80.0).contains(&latitude) {
            step -= 1;
        }
    }
    u8::try_from(step.clamp(1, i32::from(GEO_STEP_MAX))).unwrap_or(GEO_STEP_MAX)
}

/// The boxes to scan for members within `radius_meters` of `longitude`,
/// `latitude`, in the order Redis' `membersOfAllNeighbors` scans them, as
/// its score ranges `min..max`. As in Redis, a box the same as the one
/// scanned before it is skipped, but not one the same as an earlier box,
/// which is scanned again.
pub fn search_boxes(longitude: f64, latitude: f64, radius_meters: f64) -> Vec<(f64, f64)> {
    let boxes = areas_by_radius(longitude, latitude, radius_meters);
    let mut ranges = Vec::with_capacity(boxes.len());
    let mut last = None;
    for (i, hash) in boxes.iter().enumerate() {
        if *hash == GeoHash::ZERO {
            continue;
        }
        // Redis does not compare with the center box, at index 0.
        if last.is_some_and(|last: usize| last != 0 && boxes[last] == *hash) {
            continue;
        }
        ranges.push(hash.scores());
        last = Some(i);
    }
    ranges
}

/// The center box and its eight neighbours, as Redis'
/// `geohashCalculateAreasByShapeWGS84` finds them for a circle, in the
/// order center, north, south, east, west, north-east, north-west,
/// south-east, south-west. A neighbour that cannot hold a member in the
/// circle is zero.
fn areas_by_radius(longitude: f64, latitude: f64, radius_meters: f64) -> [GeoHash; 9] {
    // As Redis' `geohashBoundingBox`.
    let rad_deg = |ang: f64| ang / DEG_TO_RAD;
    let lat_delta = rad_deg(radius_meters / EARTH_RADIUS_IN_METERS);
    let long_delta_top =
        rad_deg(radius_meters / EARTH_RADIUS_IN_METERS / deg_rad(latitude + lat_delta).cos());
    let long_delta_bottom =
        rad_deg(radius_meters / EARTH_RADIUS_IN_METERS / deg_rad(latitude - lat_delta).cos());
    let long_delta = if latitude < 0.0 {
        long_delta_bottom
    } else {
        long_delta_top
    };
    let (min_lon, max_lon) = (longitude - long_delta, longitude + long_delta);
    let (min_lat, max_lat) = (latitude - lat_delta, latitude + lat_delta);

    let mut step = estimate_steps(radius_meters, latitude);
    let center = |step: u8| GeoHash {
        bits: encode_step(longitude, latitude, step),
        step,
    };
    let mut hash = center(step);
    // A step whose neighbours do not reach the box is one too fine.
    let too_fine = hash.moved(0, 1).area().latitude_max < max_lat
        || hash.moved(0, -1).area().latitude_min > min_lat
        || hash.moved(1, 0).area().longitude_max < max_lon
        || hash.moved(-1, 0).area().longitude_min > min_lon;
    if step > 1 && too_fine {
        step -= 1;
        hash = center(step);
    }
    let area = hash.area();

    let mut north = hash.moved(0, 1);
    let mut south = hash.moved(0, -1);
    let mut east = hash.moved(1, 0);
    let mut west = hash.moved(-1, 0);
    let mut north_east = hash.moved(1, 1);
    let mut north_west = hash.moved(-1, 1);
    let mut south_east = hash.moved(1, -1);
    let mut south_west = hash.moved(-1, -1);
    // Drop the neighbours the circle cannot reach.
    if step >= 2 {
        if area.latitude_min < min_lat {
            south = GeoHash::ZERO;
            south_west = GeoHash::ZERO;
            south_east = GeoHash::ZERO;
        }
        if area.latitude_max > max_lat {
            north = GeoHash::ZERO;
            north_east = GeoHash::ZERO;
            north_west = GeoHash::ZERO;
        }
        if area.longitude_min < min_lon {
            west = GeoHash::ZERO;
            south_west = GeoHash::ZERO;
            north_west = GeoHash::ZERO;
        }
        if area.longitude_max > max_lon {
            east = GeoHash::ZERO;
            south_east = GeoHash::ZERO;
            north_east = GeoHash::ZERO;
        }
    }
    [
        hash, north, south, east, west, north_east, north_west, south_east, south_west,
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_are_estimated_as_redis_does() {
        assert_eq!(estimate_steps(0.0, 0.0), 26);
        assert_eq!(estimate_steps(30_000_000.0, 0.0), 1);
        assert_eq!(estimate_steps(1000.0, 0.0), 14);
        assert_eq!(estimate_steps(1000.0, 70.0), 13);
        assert_eq!(estimate_steps(1000.0, -85.0), 12);
    }

    #[test]
    fn neighbours_wrap_around_at_the_edges() {
        let corner = GeoHash { bits: 0, step: 1 };
        // At step 1, the four cells are 0b00, 0b01, 0b10 and 0b11, with
        // longitude in the high bit.
        assert_eq!(corner.moved(1, 0).bits, 0b10);
        assert_eq!(corner.moved(-1, 0).bits, 0b10);
        assert_eq!(corner.moved(0, 1).bits, 0b01);
        assert_eq!(corner.moved(0, -1).bits, 0b01);
        assert_eq!(corner.moved(1, 1).bits, 0b11);
    }

    #[test]
    fn box_scores_cover_the_cell_at_full_precision() {
        let hash = GeoHash { bits: 5, step: 1 };
        // 5 and 6 times 2^50.
        assert_eq!(
            hash.scores(),
            (5_629_499_534_213_120.0, 6_755_399_441_055_744.0)
        );
    }
}
