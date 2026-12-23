//! Reading settings from environment variables.
//!
//! What is set but cannot be understood is an error: a broker that goes on
//! without it does something else than its operator believes. An empty variable
//! is not set, which is what `NAME=` means in a compose file.

use std::env::VarError;
use std::fmt::Display;
use std::str::FromStr;
use std::time::Duration;

type Lookup = fn(&str) -> Result<String, VarError>;

pub(crate) struct Env {
    lookup: Lookup,
    /// All of it is told at once.
    wrong: Vec<String>,
}

impl Env {
    pub(crate) fn of_process() -> Self {
        Self::of(|name| std::env::var(name))
    }

    pub(super) fn of(lookup: Lookup) -> Self {
        Self { lookup, wrong: Vec::new() }
    }

    /// `None`: not set, or wrong, which `finish` tells. What `parse` says of
    /// it ends up in the log.
    pub(crate) fn read<T>(
        &mut self,
        name: &str,
        parse: impl FnOnce(&str) -> Result<T, String>,
    ) -> Option<T> {
        let parsed = match (self.lookup)(name) {
            Ok(value) if value.is_empty() => return None,
            Ok(value) => parse(&value),
            Err(VarError::NotPresent) => return None,
            Err(VarError::NotUnicode(_)) => Err("it is not UTF-8".to_owned()),
        };
        parsed.map_err(|why| self.wrong.push(format!("{name}: {why}"))).ok()
    }

    pub(crate) fn text(&mut self, name: &str) -> Option<String> {
        self.read(name, |value| Ok(value.to_owned()))
    }

    /// What is not set stays as it is.
    pub(crate) fn set<T: FromStr<Err: Display>>(&mut self, name: &str, setting: &mut T) {
        let parse = |value: &str| value.parse().map_err(|e| format!("{value:?}: {e}"));
        if let Some(value) = self.read(name, parse) {
            *setting = value;
        }
    }

    pub(crate) fn set_seconds(&mut self, name: &str, setting: &mut Duration) {
        let mut seconds = setting.as_secs();
        self.set(name, &mut seconds);
        *setting = Duration::from_secs(seconds);
    }

    pub(crate) fn finish(self) -> Result<(), String> {
        match self.wrong.is_empty() {
            true => Ok(()),
            false => Err(self.wrong.join("; ")),
        }
    }
}
