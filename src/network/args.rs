use anyhow::{bail, Result};
use bytes::Bytes;

use crate::types::RedisError;

/// A sorted set score. NaN is rejected, as Redis does, since it has no order.
pub(crate) fn parse_score(arg: &Bytes) -> Result<f64> {
    match arg_str(arg)?.parse::<f64>() {
        Ok(score) if !score.is_nan() => Ok(score),
        _ => bail!(RedisError::InvalidFloat),
    }
}

pub(crate) fn arg_str(arg: &Bytes) -> Result<&str> {
    match std::str::from_utf8(arg) {
        Ok(s) => Ok(s),
        Err(_) => bail!("ERR invalid UTF-8 in argument"),
    }
}

pub(crate) trait Args {
    fn min_len(&self, n: usize) -> Result<()>;
    fn exact_len(&self, n: usize) -> Result<()>;
    fn bulk(&self, index: usize) -> Result<&str>;
    fn bulks_from(&self, from: usize) -> Result<Vec<&str>>;
}

impl Args for [Bytes] {
    fn min_len(&self, n: usize) -> Result<()> {
        if self.len() < n {
            bail!(RedisError::InvalidArgument)
        }
        Ok(())
    }

    fn exact_len(&self, n: usize) -> Result<()> {
        if self.len() != n {
            bail!(RedisError::InvalidArgument)
        }
        Ok(())
    }

    fn bulk(&self, i: usize) -> Result<&str> {
        let v = self.get(i).ok_or(RedisError::InvalidArgument)?;
        arg_str(v)
    }

    fn bulks_from(&self, from: usize) -> Result<Vec<&str>> {
        self.get(from..)
            .ok_or(RedisError::InvalidArgument)?
            .iter()
            .map(arg_str)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &'static str) -> Bytes {
        Bytes::from_static(s.as_bytes())
    }

    #[test]
    fn min_len_ok_when_equal_or_greater() {
        let args = [bulk("a"), bulk("b")];
        assert!(args.min_len(2).is_ok());
        assert!(args.min_len(1).is_ok());
        assert!(args.min_len(0).is_ok());
    }

    #[test]
    fn min_len_errors_when_short() {
        let args = [bulk("a")];
        let err = args.min_len(2).unwrap_err();
        assert!(err.to_string().contains("wrong number of arguments"));
    }

    #[test]
    fn exact_len_rejects_both_sides() {
        let args = [bulk("a"), bulk("b")];
        assert!(args.exact_len(2).is_ok());
        assert!(args.exact_len(1).is_err());
        assert!(args.exact_len(3).is_err());
    }

    #[test]
    fn bulk_returns_at_index() {
        let args = [bulk("a"), bulk("b")];
        assert_eq!(args.bulk(0).unwrap(), "a");
        assert_eq!(args.bulk(1).unwrap(), "b");
    }

    #[test]
    fn bulk_errors_on_out_of_bounds() {
        let args = [bulk("a")];
        assert!(args.bulk(1).is_err());
    }

    #[test]
    fn bulk_errors_on_invalid_utf8() {
        let args = [Bytes::from_static(b"\xff")];
        let err = args.bulk(0).unwrap_err();
        assert!(err.to_string().contains("invalid UTF-8"));
    }

    #[test]
    fn bulks_from_collects_remainder() {
        let args = [bulk("a"), bulk("b"), bulk("c")];
        assert_eq!(args.bulks_from(1).unwrap(), vec!["b", "c"]);
    }

    #[test]
    fn bulks_from_empty_slice_at_end() {
        let args = [bulk("a")];
        assert_eq!(args.bulks_from(1).unwrap(), Vec::<&str>::new());
    }

    #[test]
    fn bulks_from_errors_past_end() {
        let args = [bulk("a")];
        assert!(args.bulks_from(2).is_err());
    }

    #[test]
    fn bulks_from_propagates_invalid_utf8() {
        let args = [bulk("a"), Bytes::from_static(b"\xff")];
        assert!(args.bulks_from(0).is_err());
    }
}
