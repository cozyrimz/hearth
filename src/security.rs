/// Cross-site write check.
///
/// A browser that sends `Sec-Fetch-Site` may only write with `same-origin` or `none`.
/// When the header is missing, a request that already carries the session cookie is
/// refused unless `Origin` is present and not the string `null`. Requests that only
/// lack the header (curl, agents) are allowed when they are not presenting the cookie.
pub fn write_allowed(
    sec_fetch_site: Option<&str>,
    origin: Option<&str>,
    cookie_present: bool,
) -> bool {
    match sec_fetch_site {
        Some("same-origin") | Some("none") => true,
        Some(_) => false,
        None if cookie_present => match origin {
            Some(origin) if !origin.is_empty() && origin != "null" => true,
            _ => false,
        },
        None => true,
    }
}

pub fn bearer_token(header: Option<&str>) -> Option<&str> {
    let header = header?.trim();
    header
        .strip_prefix("Bearer ")
        .or_else(|| header.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|token| !token.is_empty())
}

pub fn tokens_match(expected: &str, presented: &str) -> bool {
    let a = expected.as_bytes();
    let b = presented.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (left, right) in a.iter().zip(b.iter()) {
        diff |= left ^ right;
    }
    diff == 0
}

pub fn cookie_value<'a>(cookie_header: Option<&'a str>, name: &str) -> Option<&'a str> {
    let header = cookie_header?;
    let prefix = format!("{name}=");
    for part in header.split(';') {
        let part = part.trim();
        if let Some(value) = part.strip_prefix(&prefix) {
            if !value.is_empty() {
                return Some(value);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_cross_site_writes() {
        assert!(!write_allowed(
            Some("cross-site"),
            Some("https://evil.example"),
            true
        ));
        assert!(!write_allowed(Some("same-site"), None, false));
    }

    #[test]
    fn allows_same_origin_and_none() {
        assert!(write_allowed(Some("same-origin"), None, true));
        assert!(write_allowed(Some("none"), None, false));
    }

    #[test]
    fn missing_header_without_cookie_is_allowed() {
        assert!(write_allowed(None, None, false));
    }

    #[test]
    fn cookie_write_without_origin_or_fetch_site_is_refused() {
        assert!(!write_allowed(None, None, true));
        assert!(!write_allowed(None, Some("null"), true));
        assert!(write_allowed(None, Some("http://127.0.0.1:9471"), true));
    }

    #[test]
    fn bearer_and_cookie_parse() {
        assert_eq!(bearer_token(Some("Bearer abc")), Some("abc"));
        assert_eq!(
            cookie_value(Some("other=1; hearth_token=deadbeef"), "hearth_token"),
            Some("deadbeef")
        );
        assert!(tokens_match("abc", "abc"));
        assert!(!tokens_match("abc", "abd"));
        assert!(!tokens_match("abc", "abcd"));
    }
}
