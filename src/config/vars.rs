//! Layered config source mirroring wal-g's viper: process env over a parsed
//! `--config` file. Env wins (viper `AutomaticEnv`). Never mutates process env,
//! so resolution is sound after the runtime starts (no `setenv` race)

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};

#[derive(Debug, Clone, Default)]
pub struct Vars {
    file: HashMap<String, String>,
}

impl Vars {
    /// Parse a wal-g `--config` file. dotenv `KEY=VALUE` by default (doubles as
    /// the systemd `EnvironmentFile`); JSON when the extension is `.json`. Both
    /// yield a flat UPPER_SNAKE keyspace matching wal-g/viper settings
    pub fn load(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("read config file {}", path.display()))?;
        let file = match path.extension().and_then(|e| e.to_str()) {
            Some("json") => parse_json(&content, path)?,
            _ => parse_dotenv(&content, path)?,
        };
        Ok(Self { file })
    }

    /// env-first, then config file (viper `AutomaticEnv` precedence). Non-UTF-8
    /// env values read as absent, matching `std::env::var`
    pub fn get(&self, key: &str) -> Option<String> {
        match std::env::var_os(key) {
            Some(v) => v.into_string().ok(),
            None => self.file.get(key).cloned(),
        }
    }

    pub fn get_os(&self, key: &str) -> Option<OsString> {
        std::env::var_os(key).or_else(|| self.file.get(key).map(OsString::from))
    }

    pub fn contains(&self, key: &str) -> bool {
        std::env::var_os(key).is_some() || self.file.contains_key(key)
    }

    pub fn int(&self, key: &str, default: i64) -> Result<i64> {
        match self.get(key) {
            None => Ok(default),
            Some(v) => v.parse().with_context(|| format!("parse {key}={v}")),
        }
    }

    pub fn bool(&self, key: &str, default: bool) -> Result<bool> {
        match self.get(key) {
            None => Ok(default),
            Some(v) => match v.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => Ok(true),
                "0" | "false" | "no" | "off" => Ok(false),
                _ => bail!("parse {key}={v} as bool"),
            },
        }
    }

    pub fn duration(&self, key: &str, default: Duration) -> Result<Duration> {
        match self.get(key) {
            None => Ok(default),
            Some(v) => parse_duration(&v).map_err(|e| anyhow!("{key}: {e}")),
        }
    }
}

/// Parse a Go-style duration (`time.ParseDuration`): one or more
/// `<number><unit>` segments, units ns/us/µs/ms/s/m/h, e.g. `60s`, `1h30m`,
/// `300ms`. `0` is the only unitless value. Used for `WALG_*_TIMEOUT` env +
/// daemon-client flags so values stay copy-paste compatible with wal-g.
/// Returns a `String` error so it doubles as a clap `value_parser`
pub fn parse_duration(s: &str) -> std::result::Result<Duration, String> {
    let t = s.trim();
    if t.is_empty() {
        return Err("empty duration".into());
    }
    if t == "0" {
        return Ok(Duration::ZERO);
    }
    let mut rest = t;
    let mut total = Duration::ZERO;
    while !rest.is_empty() {
        let num_end = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rest.len());
        if num_end == 0 {
            return Err(format!("invalid duration {s:?}: expected number"));
        }
        let value: f64 = rest[..num_end]
            .parse()
            .map_err(|_| format!("invalid duration {s:?}: bad number {:?}", &rest[..num_end]))?;
        rest = &rest[num_end..];
        let unit_end = rest
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(rest.len());
        let scale_ns: f64 = match &rest[..unit_end] {
            "ns" => 1.0,
            "us" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60e9,
            "h" => 3600e9,
            "" => return Err(format!("invalid duration {s:?}: missing unit")),
            other => return Err(format!("invalid duration {s:?}: unknown unit {other:?}")),
        };
        total += Duration::from_nanos((value * scale_ns) as u64);
        rest = &rest[unit_end..];
    }
    Ok(total)
}

/// dotenv `KEY=VALUE`, `export ` prefix, `#` comments. Errors on a non-comment
/// line lacking `=` or with an empty key (wal-g's viper would silently skip,
/// but a malformed wal-g.env almost always signals operator error)
fn parse_dotenv(content: &str, path: &Path) -> Result<HashMap<String, String>> {
    let mut file = HashMap::new();
    for (i, raw) in content.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let (key, val) = line
            .split_once('=')
            .ok_or_else(|| anyhow!("{}:{}: expected KEY=VALUE", path.display(), i + 1))?;
        let key = key.trim();
        if key.is_empty() {
            bail!("{}:{}: empty key", path.display(), i + 1);
        }
        file.insert(key.to_string(), unquote(val.trim()).into_owned());
    }
    Ok(file)
}

/// Flat JSON object of scalar values (wal-g/viper settings are flat keys).
/// Nested objects/arrays are unsupported and error rather than flatten silently
fn parse_json(content: &str, path: &Path) -> Result<HashMap<String, String>> {
    let obj: serde_json::Map<String, serde_json::Value> = serde_json::from_str(content)
        .with_context(|| format!("parse JSON config {}", path.display()))?;
    let mut file = HashMap::with_capacity(obj.len());
    for (key, val) in obj {
        let s = match val {
            serde_json::Value::String(s) => s,
            serde_json::Value::Bool(b) => b.to_string(),
            serde_json::Value::Number(n) => n.to_string(),
            serde_json::Value::Null => continue,
            other => bail!(
                "{}: {key} has unsupported nested value {other}; settings must be scalar",
                path.display()
            ),
        };
        file.insert(key, s);
    }
    Ok(file)
}

/// Strip one layer of matching single or double quotes, dotenv-style, and
/// unescape double-quoted values. Mirrors gotenv (viper's dotenv parser used by
/// wal-g): inside double quotes `\n`/`\r` become newline/carriage-return and
/// any other `\X` collapses to `X`, except `\$` which is preserved. Single
/// quotes and bare values are literal
fn unquote(s: &str) -> std::borrow::Cow<'_, str> {
    let b = s.as_bytes();
    let quoted = b.len() >= 2 && (b[0] == b'"' || b[0] == b'\'') && b[b.len() - 1] == b[0];
    if !quoted {
        return std::borrow::Cow::Borrowed(s);
    }
    let s = &s[1..s.len() - 1];
    if b[0] == b'\'' || !s.contains('\\') {
        return std::borrow::Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('$') => out.push_str("\\$"),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    std::borrow::Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_duration_units_and_compounds() {
        assert_eq!(parse_duration("60s").unwrap(), Duration::from_secs(60));
        assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("0").unwrap(), Duration::ZERO);
        assert_eq!(parse_duration("0s").unwrap(), Duration::ZERO);
        assert_eq!(parse_duration("300ms").unwrap(), Duration::from_millis(300));
        assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
        assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
        assert_eq!(parse_duration("1h30m").unwrap(), Duration::from_secs(5400));
        assert_eq!(parse_duration("1.5h").unwrap(), Duration::from_secs(5400));
        assert_eq!(parse_duration("500us").unwrap(), Duration::from_micros(500));
        assert_eq!(parse_duration("100ns").unwrap(), Duration::from_nanos(100));
        for bad in ["", "abc", "10", "5sec", "-5s", "s", "1x", "1.2.3s"] {
            assert!(parse_duration(bad).is_err(), "{bad:?} should not parse");
        }
    }

    #[test]
    fn unquote_unescapes_double_quoted() {
        // bare + single-quoted: literal
        assert_eq!(unquote("bare"), "bare");
        assert_eq!(unquote(r"'a\nb'"), r"a\nb");
        // double-quoted: gotenv escapes
        assert_eq!(unquote(r#""a\nb""#), "a\nb");
        assert_eq!(unquote(r#""a\rb""#), "a\rb");
        assert_eq!(unquote(r#""a\tb""#), "atb"); // \X -> X, not a tab
        assert_eq!(unquote(r#""a\\b""#), r"a\b");
        assert_eq!(unquote(r#""a\"b""#), "a\"b");
        assert_eq!(unquote(r#""a\$b""#), r"a\$b"); // \$ preserved
        assert_eq!(unquote(r#""plain""#), "plain"); // no escapes: borrows
        assert_eq!(unquote(r#""a\""#), r"a\"); // trailing backslash kept
    }

    #[test]
    fn dotenv_parses_quotes_export_and_comments() {
        let v = parse_dotenv(
            "# comment\n\
             export AWS_REGION=eu-west-3\n\
             \n\
             WALG_S3_PREFIX=\"s3://bkt\"\n\
             LIT='a\\nb'\n",
            Path::new("t.env"),
        )
        .unwrap();
        assert_eq!(v["AWS_REGION"], "eu-west-3");
        assert_eq!(v["WALG_S3_PREFIX"], "s3://bkt");
        assert_eq!(v["LIT"], "a\\nb");
    }

    #[test]
    fn dotenv_rejects_malformed_line() {
        assert!(parse_dotenv("OK=1\nnot_a_pair\n", Path::new("t.env")).is_err());
        assert!(parse_dotenv(" =v\n", Path::new("t.env")).is_err());
    }

    #[test]
    fn json_parses_scalars_and_rejects_nested() {
        let v = parse_json(
            r#"{"WALG_S3_PREFIX":"s3://bkt","WALG_THREADS":4,"WALG_USE_WAL_DELTA":true}"#,
            Path::new("t.json"),
        )
        .unwrap();
        assert_eq!(v["WALG_S3_PREFIX"], "s3://bkt");
        assert_eq!(v["WALG_THREADS"], "4");
        assert_eq!(v["WALG_USE_WAL_DELTA"], "true");
        assert!(parse_json(r#"{"A":{"nested":1}}"#, Path::new("t.json")).is_err());
        assert!(parse_json("{", Path::new("t.json")).is_err());
        let v = parse_json(r#"{"A":null}"#, Path::new("t.json")).unwrap();
        assert!(v.is_empty());
    }

    #[test]
    fn get_prefers_env_over_file() {
        // SAFETY: single-threaded test, unique key, cleaned up
        let key = "WALG_VARS_TEST_PREFERS_ENV";
        let vars = Vars {
            file: HashMap::from([(key.to_string(), "from_file".to_string())]),
        };
        assert_eq!(vars.get(key).as_deref(), Some("from_file"));
        unsafe { std::env::set_var(key, "from_env") };
        assert_eq!(vars.get(key).as_deref(), Some("from_env"));
        unsafe { std::env::remove_var(key) };
    }

    #[test]
    fn typed_accessors_fall_back_to_default() {
        let vars = Vars {
            file: HashMap::from([
                ("N".to_string(), "7".to_string()),
                ("B".to_string(), "yes".to_string()),
            ]),
        };
        assert_eq!(vars.int("N", 1).unwrap(), 7);
        assert_eq!(vars.int("MISSING", 3).unwrap(), 3);
        assert!(vars.bool("B", false).unwrap());
        assert!(!vars.bool("MISSING", false).unwrap());
    }

    #[test]
    fn load_picks_parser_by_extension() {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("c.json");
        std::fs::write(&json, r#"{"WALRUS_VARS_TEST_T":"90s"}"#).unwrap();
        let v = Vars::load(&json).unwrap();
        let t = v.duration("WALRUS_VARS_TEST_T", Duration::ZERO).unwrap();
        assert_eq!(t, Duration::from_secs(90));
        let d = v.duration("WALRUS_VARS_TEST_MISSING", Duration::from_secs(1));
        assert_eq!(d.unwrap(), Duration::from_secs(1));
        let env = dir.path().join("c.env");
        std::fs::write(&env, "WALRUS_VARS_TEST_T=soon\n").unwrap();
        let v = Vars::load(&env).unwrap();
        assert!(v.duration("WALRUS_VARS_TEST_T", Duration::ZERO).is_err());
        assert!(Vars::load(&dir.path().join("missing")).is_err());
    }
}
