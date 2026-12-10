//! Reads `youtube.com` cookies straight out of a local Firefox profile's
//! `cookies.sqlite` database. Firefox doesn't encrypt cookies on disk, and we
//! copy the database (plus any WAL/SHM journal) to a temp file first so this
//! works even while Firefox is open.

use rusqlite::{Connection, OpenFlags};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug)]
pub struct FirefoxProfile {
    pub name: String,
    pub path: PathBuf,
}

/// Returns every Firefox profile on this PC that has a `cookies.sqlite` file,
/// most recently modified first.
pub fn find_profiles() -> Vec<FirefoxProfile> {
    let mut dirs = Vec::new();
    for root in firefox_roots() {
        let profiles_dir = root.join("Profiles");
        let scan_dir = if profiles_dir.is_dir() {
            profiles_dir
        } else {
            root
        };
        let Ok(rd) = fs::read_dir(&scan_dir) else {
            continue;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            let db = path.join("cookies.sqlite");
            if db.is_file() {
                let name = entry.file_name().to_string_lossy().to_string();
                let mtime = fs::metadata(&db)
                    .and_then(|m| m.modified())
                    .unwrap_or(UNIX_EPOCH);
                dirs.push((mtime, FirefoxProfile { name, path }));
            }
        }
    }
    dirs.sort_by_key(|d| std::cmp::Reverse(d.0));
    dirs.into_iter().map(|(_, p)| p).collect()
}

fn firefox_roots() -> Vec<PathBuf> {
    let mut out = Vec::new();
    #[cfg(windows)]
    {
        if let Ok(appdata) = std::env::var("APPDATA") {
            out.push(PathBuf::from(appdata).join(r"Mozilla\Firefox"));
        }
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(home) = std::env::var("HOME") {
            out.push(PathBuf::from(home).join("Library/Application Support/Firefox"));
        }
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        if let Ok(home) = std::env::var("HOME") {
            let h = PathBuf::from(home);
            out.push(h.join(".mozilla/firefox"));
            out.push(h.join("snap/firefox/common/.mozilla/firefox"));
            out.push(h.join(".var/app/org.mozilla.firefox/.mozilla/firefox"));
        }
    }
    out
}

/// Copies `cookies.sqlite` (and WAL/SHM if present) to a temp folder, reads
/// non-expired `youtube.com` cookies into a `Cookie` header string, and deletes
/// the temp copies before returning.
pub fn read_youtube_cookies(profile_dir: &Path) -> Result<String, String> {
    let src = profile_dir.join("cookies.sqlite");
    if !src.is_file() {
        return Err("No cookies.sqlite found in that Firefox profile.".into());
    }
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_dir = std::env::temp_dir().join(format!("chatmod-ff-{}-{stamp}", std::process::id()));
    fs::create_dir_all(&tmp_dir).map_err(|e| format!("Couldn't create temp folder: {e}"))?;
    let _cleanup = TempDirGuard(tmp_dir.clone());

    let dst = tmp_dir.join("cookies.sqlite");
    fs::copy(&src, &dst)
        .map_err(|e| format!("Couldn't copy Firefox cookies (try closing Firefox): {e}"))?;
    for suffix in ["-wal", "-shm"] {
        let s = profile_dir.join(format!("cookies.sqlite{suffix}"));
        if s.is_file() {
            let _ = fs::copy(&s, tmp_dir.join(format!("cookies.sqlite{suffix}")));
        }
    }

    query_youtube_cookies(&dst)
}

fn query_youtube_cookies(db_path: &Path) -> Result<String, String> {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("Couldn't open Firefox cookie database: {e}"))?;

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    // Firefox stores `expiry` in seconds (older versions) or milliseconds (newer
    // versions, > 10^12). Keep session cookies (0) and any unexpired cookie.
    let mut stmt = conn
        .prepare(
            "SELECT name, value FROM moz_cookies \
             WHERE (host = '.youtube.com' OR host = 'youtube.com' OR host = 'www.youtube.com') \
               AND (expiry = 0 \
                    OR (expiry < 100000000000 AND expiry > ?1) \
                    OR (expiry >= 100000000000 AND expiry > ?2))",
        )
        .map_err(|e| format!("Couldn't read Firefox cookies: {e}"))?;

    let rows = stmt
        .query_map([now_secs, now_secs * 1000], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .map_err(|e| format!("Couldn't read Firefox cookies: {e}"))?;

    let mut pairs: Vec<(String, String)> = Vec::new();
    for row in rows.flatten() {
        let (k, v) = row;
        if k.is_empty() || v.is_empty() {
            continue;
        }
        if let Some(existing) = pairs.iter_mut().find(|(ek, _)| *ek == k) {
            existing.1 = v;
        } else {
            pairs.push((k, v));
        }
    }

    let has = |n: &str| pairs.iter().any(|(k, _)| k == n);
    if !(has("SAPISID") || has("__Secure-3PAPISID")) {
        return Err("No YouTube login found in that Firefox profile. \
             Open youtube.com in Firefox, sign in, and try again."
            .into());
    }

    Ok(pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("; "))
}

struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_unexpired_youtube_cookies_only() {
        let tmp = std::env::temp_dir().join(format!("chatmod-ff-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let _g = TempDirGuard(tmp.clone());

        let db = tmp.join("cookies.sqlite");
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE moz_cookies (name TEXT, value TEXT, host TEXT, expiry INTEGER)",
            [],
        )
        .unwrap();
        let future = 4_000_000_000i64;
        let past = 1_000_000_000i64;
        for (n, v, h, e) in [
            ("SAPISID", "good_sid", ".youtube.com", future),
            ("LOGIN_INFO", "info123", ".youtube.com", future * 1000),
            ("OLD", "expired", ".youtube.com", past),
            ("OTHER", "nope", ".example.com", future),
            ("SESS", "sess_val", "www.youtube.com", 0),
        ] {
            conn.execute(
                "INSERT INTO moz_cookies VALUES (?1, ?2, ?3, ?4)",
                (n, v, h, e),
            )
            .unwrap();
        }
        drop(conn);

        let header = read_youtube_cookies(&tmp).unwrap();
        assert!(header.contains("SAPISID=good_sid"));
        assert!(header.contains("LOGIN_INFO=info123"));
        assert!(header.contains("SESS=sess_val"));
        assert!(!header.contains("OLD="));
        assert!(!header.contains("OTHER="));
    }

    #[test]
    fn errors_when_not_signed_in() {
        let tmp = std::env::temp_dir().join(format!("chatmod-ff-empty-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let _g = TempDirGuard(tmp.clone());

        let db = tmp.join("cookies.sqlite");
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE moz_cookies (name TEXT, value TEXT, host TEXT, expiry INTEGER)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO moz_cookies VALUES ('VISITOR_INFO1_LIVE', 'v', '.youtube.com', 0)",
            [],
        )
        .unwrap();
        drop(conn);

        let err = read_youtube_cookies(&tmp).unwrap_err();
        assert!(err.contains("No YouTube login found"));
    }
}
