//! Atomic ACL file loading and saving with full validation.
use super::Acl;
use super::selector::User;
use rr_kernel::Reply;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
};

fn line_error(line: usize, msg: &str) -> Reply {
    Reply::Error(format!("ERR Error loading ACLs, line {line}: {msg}"))
}

/// Split an ACL line into tokens while keeping parenthesized selectors intact.
pub(crate) fn tokens(line: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut escape = false;
    for ch in line.chars() {
        if escape {
            cur.push(ch);
            escape = false;
            continue;
        }
        if ch == '\\' {
            escape = true;
            continue;
        }
        if let Some(q) = quote {
            if ch == q {
                quote = None;
            } else {
                cur.push(ch);
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            quote = Some(ch);
            continue;
        }
        if ch == '(' {
            depth += 1;
            cur.push(ch);
            continue;
        }
        if ch == ')' && depth > 0 {
            depth -= 1;
            cur.push(ch);
            continue;
        }
        if ch.is_whitespace() && depth == 0 {
            if !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
            }
        } else {
            cur.push(ch);
        }
    }
    if depth != 0 {
        return Err("unbalanced selector".into());
    }
    if quote.is_some() {
        return Err("unterminated quote".into());
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    Ok(out)
}

impl Acl {
    pub(crate) fn parse_file(text: &str) -> Result<BTreeMap<String, User>, Reply> {
        let mut users = BTreeMap::new();
        for (idx, raw) in text.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let toks = tokens(line).map_err(|e| line_error(idx + 1, &e))?;
            if toks.len() < 3 || !toks[0].eq_ignore_ascii_case("user") {
                return Err(line_error(idx + 1, "syntax error"));
            }
            let name = toks[1].clone();
            if name.is_empty() || name.contains([' ', '\0']) {
                return Err(line_error(
                    idx + 1,
                    "Usernames can't contain spaces or null characters",
                ));
            }
            let mut u = User::new(&name);
            let mut i = 2;
            while i < toks.len() {
                let t = &toks[i];
                if t.starts_with('(') {
                    let mut joined = t.clone();
                    while !joined.ends_with(')') && i + 1 < toks.len() {
                        i += 1;
                        joined.push(' ');
                        joined.push_str(&toks[i]);
                    }
                    u.apply_selector(&joined).map_err(|e| match e {
                        Reply::Error(m) => line_error(idx + 1, &m),
                        other => other,
                    })?;
                } else {
                    u.apply_rule(t).map_err(|e| match e {
                        Reply::Error(m) => line_error(idx + 1, &m),
                        other => other,
                    })?;
                }
                i += 1;
            }
            if users.contains_key(&name) {
                return Err(line_error(
                    idx + 1,
                    &format!("Duplicate user '{name}' found"),
                ));
            }
            users.insert(name, u);
        }
        if !users.contains_key("default") {
            users.insert("default".into(), User::default_user());
        }
        Ok(users)
    }
    pub(crate) fn load_path(&self, path: &Path) -> Result<(), Reply> {
        let text = fs::read_to_string(path).map_err(|e| {
            Reply::Error(format!(
                "ERR Error loading ACLs, opening file '{}': {e}",
                path.display()
            ))
        })?;
        let users = Self::parse_file(&text)?;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.users = users;
        drop(st);
        self.bump_generation();
        Ok(())
    }
    pub(crate) fn save_path(&self, path: &Path) -> Result<(), Reply> {
        let body = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = String::new();
            for u in st.users.values() {
                out.push_str(&u.list_line());
                out.push('\n');
            }
            out
        };
        let fail = |e: io::Error| Reply::Error(format!("ERR Error saving ACL file: {e}"));
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let name = path
            .file_name()
            .map(|x| x.to_string_lossy().to_string())
            .unwrap_or_else(|| "users.acl".into());
        let tmp = parent.join(format!(".{name}.{}.tmp", std::process::id()));
        let result = (|| -> io::Result<()> {
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp)?;
            f.write_all(body.as_bytes())?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp, path)?;
            File::open(parent)?.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result.map_err(fail)
    }
}
