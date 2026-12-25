//! Geohashes, as the scores of a sorted set: the bits of a longitude `x` and a
//! latitude `y`, interleaved from the highest.
//!
//! ```text
//! x25 y25 | x24 y24 | ... | x0 y0        52 bits, which an f64 holds exactly
//! ```
//!
//! Each pair of bits picks a quarter of the cell that the bits before it name:
//!
//! ```text
//! north    01 | 11
//!          ---+---
//! south    00 | 10
//!         west  east
//! ```
//!
//! So the places in one cell share their first bits, and are one range of scores.
//!
//! Parts are ported from Redis' `geohash.c` and `geohash_helper.c`:
//! Copyright (c) 2013-2014 yinqiwen, Matt Stancliff, Redis Ltd.
//! BSD licence: see `THIRD_PARTY_NOTICES.md`.

// Constants for EPSG:3857 (Web Mercator projection) coordinate ranges
pub(super) const MIN_LATITUDE: f64 = -85.051_128_78;
pub(super) const MAX_LATITUDE: f64 = 85.051_128_78;
pub(super) const MIN_LONGITUDE: f64 = -180.0;
pub(super) const MAX_LONGITUDE: f64 = 180.0;

/// The bits per coordinate of a sorted-set score, as Redis' `GEO_STEP_MAX`.
pub(super) const GEO_STEP_MAX: u8 = 26;

pub(super) const LATITUDE_RANGE: f64 = MAX_LATITUDE - MIN_LATITUDE;
pub(super) const LONGITUDE_RANGE: f64 = MAX_LONGITUDE - MIN_LONGITUDE;

// Earth's quadratic mean radius for WGS-84 in meters
pub(super) const EARTH_RADIUS_IN_METERS: f64 = 6_372_797.560_856;
pub(super) const DEG_TO_RAD: f64 = std::f64::consts::PI / 180.0;

/// Validates that the given latitude and longitude are within the valid ranges
/// for EPSG:3857 (Web Mercator projection) as used by Redis.
#[must_use]
pub fn is_valid_coordinate(latitude: f64, longitude: f64) -> bool {
    (MIN_LATITUDE..=MAX_LATITUDE).contains(&latitude)
        && (MIN_LONGITUDE..=MAX_LONGITUDE).contains(&longitude)
}

pub(super) fn deg_rad(ang: f64) -> f64 {
    ang * DEG_TO_RAD
}

/// Calculate distance using simplified haversine great circle distance formula.
/// Given longitude diff is 0 the asin(sqrt(a)) on the haversine is asin(sin(abs(u))).
/// arcsin(sin(x)) equal to x when x ∈[−π/2,π/2]. Given latitude is between [−π/2,π/2]
/// we can simplify arcsin(sin(x)) to x.
pub(super) fn get_lat_distance(lat1_deg: f64, lat2_deg: f64) -> f64 {
    EARTH_RADIUS_IN_METERS * (deg_rad(lat2_deg) - deg_rad(lat1_deg)).abs()
}

/// Calculate distance using haversine great circle distance formula.
#[must_use]
pub fn get_distance(lon1_deg: f64, lat1_deg: f64, lon2_deg: f64, lat2_deg: f64) -> f64 {
    let lon1_rad = deg_rad(lon1_deg);
    let lon2_rad = deg_rad(lon2_deg);
    let v = ((lon2_rad - lon1_rad) / 2.0).sin();

    if v == 0.0 {
        return get_lat_distance(lat1_deg, lat2_deg);
    }

    let lat1_rad = deg_rad(lat1_deg);
    let lat2_rad = deg_rad(lat2_deg);
    let u = ((lat2_rad - lat1_rad) / 2.0).sin();
    let a = u * u + lat1_rad.cos() * lat2_rad.cos() * v * v;

    2.0 * EARTH_RADIUS_IN_METERS * a.sqrt().asin()
}

#[must_use]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub fn encode(latitude: f64, longitude: f64) -> u64 {
    let normalized_latitude = 2.0_f64.powi(26) * (latitude - MIN_LATITUDE) / LATITUDE_RANGE;
    let normalized_longitude = 2.0_f64.powi(26) * (longitude - MIN_LONGITUDE) / LONGITUDE_RANGE;

    let lat_int = normalized_latitude as u32;
    let lon_int = normalized_longitude as u32;

    interleave(lat_int, lon_int)
}

/// The geohash of `step` bits per coordinate of a valid coordinate, as
/// Redis' `geohashEncode` computes it.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub(super) fn encode_step(longitude: f64, latitude: f64, step: u8) -> u64 {
    let cells = f64::from(1_u32 << step);
    let lat_offset = (latitude - MIN_LATITUDE) / LATITUDE_RANGE * cells;
    let long_offset = (longitude - MIN_LONGITUDE) / LONGITUDE_RANGE * cells;
    interleave(lat_offset as u32, long_offset as u32)
}

/// The latitude and longitude of a sorted-set score, as Redis'
/// `decodeGeohash` reads it. Any score decodes, as in Redis: its
/// `(uint64_t)` cast saturates on the reference build, as `as` does, so a
/// negative score reads as 0 and one past `u64::MAX`, or +inf, as
/// `u64::MAX`.
#[must_use]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub fn decode_score(score: f64) -> (f64, f64) {
    decode(score as u64)
}

#[must_use]
pub fn decode(geo_code: u64) -> (f64, f64) {
    convert_grid_numbers_to_coordinates(geo_code)
}

fn interleave(x: u32, y: u32) -> u64 {
    let x_spread = spread_int32_to_int64(x);
    let y_spread = spread_int32_to_int64(y);
    let y_shifted = y_spread << 1;
    x_spread | y_shifted
}

/// Spreads a 32-bit integer to 64-bit by interleaving zeros.
fn spread_int32_to_int64(v: u32) -> u64 {
    let mut result = u64::from(v);
    result = (result | (result << 16)) & 0x0000_FFFF_0000_FFFF;
    result = (result | (result << 8)) & 0x00FF_00FF_00FF_00FF;
    result = (result | (result << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
    result = (result | (result << 2)) & 0x3333_3333_3333_3333;
    (result | (result << 1)) & 0x5555_5555_5555_5555
}

/// Compacts a 64-bit integer back to 32-bit by removing interleaved zeros.
#[allow(clippy::cast_possible_truncation)]
fn compact_int64_to_int32(v: u64) -> u32 {
    let mut result = v & 0x5555_5555_5555_5555;
    result = (result | (result >> 1)) & 0x3333_3333_3333_3333;
    result = (result | (result >> 2)) & 0x0F0F_0F0F_0F0F_0F0F;
    result = (result | (result >> 4)) & 0x00FF_00FF_00FF_00FF;
    result = (result | (result >> 8)) & 0x0000_FFFF_0000_FFFF;
    ((result | (result >> 16)) & 0x0000_0000_FFFF_FFFF) as u32
}

/// The cell a geohash names, as Redis' `geohashDecode` finds it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Area {
    pub latitude_min: f64,
    pub latitude_max: f64,
    pub longitude_min: f64,
    pub longitude_max: f64,
}

/// The cell of `bits`, a geohash of `step` bits per coordinate, as Redis'
/// `geohashDecode` finds it. Bits past the step give cell numbers past
/// `2^step`, as a score that is not a geohash does: as in Redis, the
/// cell's upper edge then wraps around as a `u32`.
pub(super) fn area(bits: u64, step: u8) -> Area {
    let latitude_cell = compact_int64_to_int32(bits);
    let longitude_cell = compact_int64_to_int32(bits >> 1);
    let cells = f64::from(1_u32 << step);
    let edge = |min: f64, range: f64, cell: u32| min + (f64::from(cell) / cells) * range;
    Area {
        latitude_min: edge(MIN_LATITUDE, LATITUDE_RANGE, latitude_cell),
        latitude_max: edge(MIN_LATITUDE, LATITUDE_RANGE, latitude_cell.wrapping_add(1)),
        longitude_min: edge(MIN_LONGITUDE, LONGITUDE_RANGE, longitude_cell),
        longitude_max: edge(
            MIN_LONGITUDE,
            LONGITUDE_RANGE,
            longitude_cell.wrapping_add(1),
        ),
    }
}

/// The midpoint of the cell of a full-precision geohash, as Redis'
/// `geohashDecodeAreaToLongLat` finds it: clamped to the valid
/// coordinates, as a score that is not a geohash may be past them.
fn convert_grid_numbers_to_coordinates(geo_code: u64) -> (f64, f64) {
    let area = area(geo_code, GEO_STEP_MAX);
    let latitude =
        f64::midpoint(area.latitude_min, area.latitude_max).clamp(MIN_LATITUDE, MAX_LATITUDE);
    let longitude =
        f64::midpoint(area.longitude_min, area.longitude_max).clamp(MIN_LONGITUDE, MAX_LONGITUDE);
    (latitude, longitude)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_coordinates() {
        assert!(is_valid_coordinate(-85.051_128_78, -180.0));
        assert!(is_valid_coordinate(85.051_128_78, 180.0));
        assert!(is_valid_coordinate(0.0, 0.0));

        assert!(is_valid_coordinate(40.7128, -74.0060)); // New York
        assert!(is_valid_coordinate(51.5074, -0.1278)); // London
        assert!(is_valid_coordinate(-33.8688, 151.2093)); // Sydney
    }

    #[test]
    fn test_invalid_coordinates() {
        assert!(!is_valid_coordinate(90.0, 0.0));
        assert!(!is_valid_coordinate(85.051_128_79, 0.0));

        assert!(!is_valid_coordinate(-90.0, 0.0));
        assert!(!is_valid_coordinate(-85.051_128_79, 0.0));

        assert!(!is_valid_coordinate(0.0, 180.1));
        assert!(!is_valid_coordinate(0.0, 200.0));

        assert!(!is_valid_coordinate(0.0, -180.1));
        assert!(!is_valid_coordinate(0.0, -200.0));

        assert!(!is_valid_coordinate(90.0, 200.0));
    }

    #[test]
    fn test_distance_calculation() {
        let ny_lat = 40.7128;
        let ny_lon = -74.0060;
        let london_lat = 51.5074;
        let london_lon = -0.1278;

        let distance = get_distance(ny_lon, ny_lat, london_lon, london_lat);
        // Expected distance is approximately 5570 km
        assert!(distance > 5_500_000.0 && distance < 5_600_000.0);

        let same_point_distance = get_distance(ny_lon, ny_lat, ny_lon, ny_lat);
        assert!(same_point_distance < 1.0);

        let lat_distance = get_lat_distance(ny_lat, london_lat);
        assert!(lat_distance > 1_000_000.0 && lat_distance < 2_000_000.0);
    }
}
