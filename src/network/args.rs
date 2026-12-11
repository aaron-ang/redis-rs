use anyhow::{bail, Result};
use bytes::Bytes;

use crate::data::string2ll;
use crate::types::{quotable, Command, RedisError};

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

/// The command's name as Redis quotes it in errors: lowercase, and with
/// its subcommand after a `|`, as `config|get`.
pub(crate) fn command_name(command: Command, args: &[Bytes]) -> String {
    let sub = args.first().and_then(|name| command.subcommand(name));
    match sub {
        Some(sub) => sub.name.to_owned(),
        _ => command.to_string().to_ascii_lowercase(),
    }
}

/// Check the number of arguments against the command's arity, as Redis
/// does before running any command, and that its subcommand exists.
pub(crate) fn check_arity(command: Command, args: &[Bytes]) -> Result<()> {
    let arity = match args.first() {
        Some(name) if command.has_subcommands() => match command.subcommand(name) {
            Some(sub) => sub.arity,
            None => bail!(RedisError::UnknownSubcommand(quotable(name), command)),
        },
        _ => command.arity(),
    };
    // Counting the name, as Redis does.
    let words = i64::try_from(args.len())
        .unwrap_or(i64::MAX)
        .saturating_add(1);
    let arity = i64::from(arity);
    if (arity > 0 && words != arity) || words < -arity {
        bail!(RedisError::WrongArity(command_name(command, args)))
    }
    Ok(())
}

/// Name the command in an arity error a handler raised.
pub(crate) fn name_arity_error(
    error: anyhow::Error,
    command: Command,
    args: &[Bytes],
) -> anyhow::Error {
    match error.downcast_ref::<RedisError>() {
        Some(RedisError::InvalidArgument) => {
            RedisError::WrongArity(command_name(command, args)).into()
        }
        _ => error,
    }
}

/// An integer argument, as Redis' `getLongLongFromObjectOrReply` reads it.
pub(crate) fn integer_arg(word: &[u8]) -> Result<i64> {
    std::str::from_utf8(word)
        .ok()
        .and_then(string2ll)
        .ok_or_else(|| RedisError::InvalidInteger.into())
}

/// Whether `word` names the option `name`, compared as Redis's `strcasecmp`
/// does, which stops at a NUL byte.
pub(crate) fn is_option(word: &[u8], name: &[u8]) -> bool {
    word.split(|&b| b == 0)
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case(name))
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

    fn arity_error(command: Command, args: &[Bytes]) -> String {
        check_arity(command, args).unwrap_err().to_string()
    }

    #[test]
    fn arity_errors_name_the_command_in_lowercase() {
        assert_eq!(
            arity_error(Command::XAdd, &[bulk("s")]),
            "ERR wrong number of arguments for 'xadd' command"
        );
        assert_eq!(
            arity_error(Command::Get, &[bulk("a"), bulk("b")]),
            "ERR wrong number of arguments for 'get' command"
        );
        assert_eq!(
            arity_error(Command::BLPop, &[bulk("a")]),
            "ERR wrong number of arguments for 'blpop' command"
        );
        assert!(check_arity(Command::Get, &[bulk("a")]).is_ok());
        assert!(check_arity(Command::Del, &[bulk("a"), bulk("b"), bulk("c")]).is_ok());
    }

    #[test]
    fn arity_errors_name_the_subcommand() {
        assert_eq!(
            arity_error(Command::Config, &[bulk("GET")]),
            "ERR wrong number of arguments for 'config|get' command"
        );
        assert_eq!(
            arity_error(Command::Acl, &[bulk("whoami"), bulk("x")]),
            "ERR wrong number of arguments for 'acl|whoami' command"
        );
        // Without a subcommand, the command itself is short.
        assert_eq!(
            arity_error(Command::Config, &[]),
            "ERR wrong number of arguments for 'config' command"
        );
        assert!(check_arity(Command::Config, &[bulk("get"), bulk("dir")]).is_ok());
    }

    #[test]
    fn unknown_subcommand_is_reported_before_arity() {
        assert_eq!(
            arity_error(Command::Config, &[bulk("foo")]),
            "ERR unknown subcommand 'foo'. Try CONFIG HELP."
        );
    }

    #[test]
    fn handler_arity_errors_get_the_command_name() {
        let named = name_arity_error(
            RedisError::InvalidArgument.into(),
            Command::Config,
            &[bulk("get")],
        );
        assert_eq!(
            named.to_string(),
            "ERR wrong number of arguments for 'config|get' command"
        );
        let other = name_arity_error(RedisError::SyntaxError.into(), Command::Get, &[]);
        assert_eq!(other.to_string(), "ERR syntax error");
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
