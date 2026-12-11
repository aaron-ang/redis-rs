//! The server commands that save and stop it, and report on it: `SAVE`,
//! `BGSAVE`, `LASTSAVE`, `SHUTDOWN`, `TIME` and `ROLE`.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Result};
use bytes::Bytes;
use resp::Value;

use super::{unless_closed, Response, Server};
use crate::network::clients::Blocked;
use crate::network::persistence::ShutdownFlags;
use crate::network::role::LinkState;
use crate::types::RedisError;

const OK: Response = Response::Static(b"+OK\r\n");
const IN_PROGRESS: &str = "ERR Background save already in progress";

impl Server {
    // SAVE
    pub(super) fn handle_save(&self) -> Result<Response> {
        let persistence = &self.config.persistence;
        if persistence.bgsave_in_progress() {
            bail!(IN_PROGRESS);
        }
        self.config.replication.count_rdb_save();
        match persistence.save(&self.config) {
            Ok(()) => Ok(OK),
            Err(e) => {
                eprintln!("Error saving the DB: {e:?}");
                bail!("ERR")
            }
        }
    }

    // BGSAVE [SCHEDULE]
    pub(super) fn handle_bgsave(&self, args: &[Bytes]) -> Result<Value> {
        let schedule = match args {
            [] => false,
            [option] if option.eq_ignore_ascii_case(b"schedule") => true,
            _ => bail!(RedisError::SyntaxError),
        };
        let persistence = &self.config.persistence;
        // A replica's AOF restart, the only other background write here,
        // stands for Redis' AOF child.
        let restarting = self.config.aof.as_ref().is_some_and(|aof| aof.restarting());
        if persistence.bgsave_in_progress() {
            bail!(IN_PROGRESS);
        }
        if restarting || self.in_exec {
            if schedule || self.in_exec {
                persistence.schedule();
                return Ok(Value::String("Background saving scheduled".into()));
            }
            bail!(
                "ERR Another child process is active (AOF?): can't BGSAVE right now. Use BGSAVE \
                 SCHEDULE in order to schedule a BGSAVE whenever possible."
            );
        }
        persistence.start_bgsave(&self.config);
        Ok(Value::String("Background saving started".into()))
    }

    // LASTSAVE
    pub(super) fn handle_lastsave(&self) -> Value {
        Value::Integer(self.config.persistence.lastsave())
    }

    // SHUTDOWN [NOSAVE | SAVE] [NOW] [FORCE] [ABORT]
    pub(super) async fn handle_shutdown(&mut self, args: &[Bytes]) -> Result<Response> {
        let mut flags = ShutdownFlags::default();
        let mut abort = false;
        for arg in args {
            let arg = arg.to_ascii_lowercase();
            match &arg[..] {
                b"nosave" => flags.nosave = true,
                b"save" => flags.save = true,
                b"now" => flags.now = true,
                b"force" => flags.force = true,
                b"abort" => abort = true,
                _ => bail!(RedisError::SyntaxError),
            }
        }
        let any_flag = flags.nosave || flags.save || flags.now || flags.force;
        if (abort && any_flag) || (flags.nosave && flags.save) {
            bail!(RedisError::SyntaxError);
        }
        let shutdown = std::rc::Rc::clone(&self.config.shutdown);
        if abort {
            if shutdown.abort(&self.config) {
                return Ok(OK);
            }
            bail!("ERR No shutdown in progress.");
        }
        // Elements put back by clients that hung up, which other clients
        // already see, go to the AOF and replicas before the final flush
        // and before the wait for replicas, as `SHUTDOWN` never finishes to
        // send them with its own write.
        self.propagate(None);
        // Blocked, but not for `CLIENT UNBLOCK` to end, as in Redis. Once
        // the server exits, it never replies.
        let config = self.config.clone();
        self.client.set_blocked(Some(Blocked::Shutdown));
        let waited = unless_closed(
            &mut self.conn,
            &mut self.hung_up,
            None,
            shutdown.shut_down(&config, flags),
        )
        .await;
        self.client.set_blocked(None);
        waited?;
        bail!("ERR Errors trying to SHUTDOWN. Check logs.")
    }

    // TIME
    #[allow(clippy::unused_self)]
    pub(super) fn handle_time(&self) -> Value {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Value::Array(vec![
            Value::Bulk(now.as_secs().to_string()),
            Value::Bulk(now.subsec_micros().to_string()),
        ])
    }

    // ROLE
    pub(super) fn handle_role(&self) -> Value {
        let hub = &self.config.replication;
        let offset = |offset: usize| Value::Integer(i64::try_from(offset).unwrap_or(i64::MAX));
        let role = &self.config.role;
        if let (Some((host, port)), Some(link)) = (role.leader(), role.link()) {
            let state = link.state.get();
            // As Redis' `master->reploff`: only with a link.
            let reploff = if state == LinkState::Connected {
                offset(hub.offset())
            } else {
                Value::Integer(-1)
            };
            return Value::Array(vec![
                Value::Bulk("slave".into()),
                Value::Bulk(host),
                Value::Integer(port.into()),
                Value::Bulk(state.name().into()),
                reploff,
            ]);
        }
        let replicas = hub
            .online_replicas()
            .into_iter()
            .map(|(ip, port, acked)| {
                Value::Array(vec![
                    Value::Bulk(ip),
                    Value::Bulk(port.to_string()),
                    Value::Bulk(acked.to_string()),
                ])
            })
            .collect();
        Value::Array(vec![
            Value::Bulk("master".into()),
            offset(hub.offset()),
            Value::Array(replicas),
        ])
    }
}
