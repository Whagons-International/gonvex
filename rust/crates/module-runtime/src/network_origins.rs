//! Action `networkOrigins` policy matching.
//!
//! Actions declare either exact HTTP(S) origins (for example
//! `"https://api.openai.com"` or `"http://127.0.0.1:8080"`) or the HTTPS-only
//! wildcard `"https://*"` for public web targets. Exact entries match literally
//! by scheme, host, and port; the wildcard only permits HTTPS URLs without
//! embedded credentials that target public hosts (never `http://`, never
//! loopback/private/link-local/metadata addresses or single-label internal
//! hostnames).

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use url::{Host, Url};

/// The only supported wildcard entry in Action `networkOrigins`.
pub const HTTPS_WILDCARD_ORIGIN: &str = "https://*";

const BLOCKED_HOSTNAMES: &[&str] = &[
    "localhost",
    "metadata",
    "metadata.google.com",
    "instance-data",
];

const BLOCKED_SUFFIXES: &[&str] = &[
    ".localhost",
    ".local",
    ".internal",
    ".localdomain",
    ".home.arpa",
    ".lan",
    ".intranet",
    ".corp",
];

/// Parsed `actionCapabilities.networkOrigins` allowlist for one Action.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AllowedNetworkOrigins {
    exact: BTreeSet<String>,
    exact_hosts: BTreeSet<String>,
    allow_any_https: bool,
}

impl AllowedNetworkOrigins {
    /// Parse declared `networkOrigins` strings into an allowlist.
    ///
    /// Exact HTTP(S) origins match literally. Only `"https://*"` enables
    /// public-HTTPS wildcard matching; other wildcard forms such as
    /// `"http://*"` or `"https://*.example.com"` grant no access.
    pub fn from_declared<I, S>(origins: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut exact = BTreeSet::new();
        let mut exact_hosts = BTreeSet::new();
        let mut allow_any_https = false;

        for raw in origins {
            let entry = raw.as_ref().trim();
            if entry == HTTPS_WILDCARD_ORIGIN {
                allow_any_https = true;
                continue;
            }
            let Ok(parsed) = Url::parse(entry) else {
                continue;
            };
            if !matches!(parsed.scheme(), "http" | "https")
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || has_wildcard_host(&parsed)
                || parsed.origin().ascii_serialization() != entry
            {
                continue;
            }
            if let Some(host) = parsed.host_str() {
                exact_hosts.insert(host.to_ascii_lowercase());
            }
            exact.insert(entry.to_owned());
        }

        Self {
            exact,
            exact_hosts,
            allow_any_https,
        }
    }

    /// True when the Action declared the `"https://*"` wildcard origin.
    pub fn allows_any_https(&self) -> bool {
        self.allow_any_https
    }

    /// Lowercased hostnames explicitly declared as exact origins.
    pub fn exact_hosts(&self) -> &BTreeSet<String> {
        &self.exact_hosts
    }

    /// True when `url` is permitted by either an exact origin entry or the
    /// `"https://*"` public-HTTPS wildcard.
    pub fn permits_url(&self, url: &Url) -> bool {
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || has_wildcard_host(url)
        {
            return false;
        }
        let exact_origin = url.origin().ascii_serialization();
        if self.exact.contains(&exact_origin) {
            return true;
        }
        if !self.allow_any_https {
            return false;
        }
        url.scheme() == "https"
            && url.username().is_empty()
            && url.password().is_none()
            && is_public_url_host(url)
    }

    /// Parse `raw` as an absolute URL and check [`Self::permits_url`].
    pub fn permits_raw_url(&self, raw: &str) -> bool {
        Url::parse(raw.trim()).is_ok_and(|url| self.permits_url(&url))
    }
}

fn has_wildcard_host(url: &Url) -> bool {
    url.host_str().is_some_and(|host| host.contains('*'))
}

/// True when `url` targets a syntactically public hostname or public IP literal.
pub fn is_public_url_host(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(addr)) => is_public_ipv4(addr),
        Some(Host::Ipv6(addr)) => is_public_ipv6(addr),
        Some(Host::Domain(domain)) => is_public_domain(domain),
        None => false,
    }
}

fn is_public_domain(domain: &str) -> bool {
    let host = domain.to_ascii_lowercase();
    let trimmed = host.trim_end_matches('.');
    if trimmed.is_empty() || trimmed.contains('*') || !trimmed.contains('.') {
        return false;
    }
    if trimmed.split('.').any(|label| label.is_empty()) {
        return false;
    }
    if BLOCKED_HOSTNAMES.contains(&trimmed)
        || BLOCKED_SUFFIXES
            .iter()
            .any(|suffix| trimmed.ends_with(suffix))
    {
        return false;
    }
    true
}

/// True when `address` is a globally routable public IP address (not loopback,
/// RFC1918 private, link-local/metadata, CGNAT, multicast, documentation,
/// unspecified, or IPv6 transition/mapped encodings of private IPv4 space).
pub fn is_public_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(addr) => is_public_ipv4(addr),
        IpAddr::V6(addr) => is_public_ipv6(addr),
    }
}

fn is_public_ipv4(addr: Ipv4Addr) -> bool {
    let [a, b, c, _] = addr.octets();
    !addr.is_private()
        && !addr.is_loopback()
        && !addr.is_link_local()
        && !addr.is_broadcast()
        && !addr.is_documentation()
        && !addr.is_unspecified()
        && !addr.is_multicast()
        && a != 0
        && !(a == 100 && (64..=127).contains(&b))
        && !(a == 192 && b == 0 && (c == 0 || c == 2))
        && !(a == 192 && b == 88 && c == 99)
        && !(a == 198 && (b == 18 || b == 19))
        && a < 240
}

fn is_public_ipv6(addr: Ipv6Addr) -> bool {
    if let Some(v4) = addr.to_ipv4_mapped() {
        return is_public_ipv4(v4);
    }
    let segments = addr.segments();
    // ::, ::1, and deprecated IPv4-compatible ::a.b.c.d
    if segments[..6].iter().all(|&segment| segment == 0) {
        return false;
    }
    // NAT64 well-known prefix 64:ff9b::/96 reaches IPv4 space.
    if segments[0] == 0x0064 && segments[1] == 0xff9b {
        return false;
    }
    // 6to4 embeds an IPv4 address in segments 1 and 2.
    if segments[0] == 0x2002 {
        let embedded = Ipv4Addr::new(
            (segments[1] >> 8) as u8,
            (segments[1] & 0xff) as u8,
            (segments[2] >> 8) as u8,
            (segments[2] & 0xff) as u8,
        );
        return is_public_ipv4(embedded);
    }
    // Teredo (2001:0000::/32), documentation (2001:db8::/32), discard (100::/64),
    // deprecated site-local (fec0::/10).
    if (segments[0] == 0x2001 && (segments[1] == 0 || segments[1] == 0x0db8))
        || (segments[0] == 0x0100 && segments[1] == 0 && segments[2] == 0 && segments[3] == 0)
        || (segments[0] & 0xffc0) == 0xfec0
    {
        return false;
    }
    !addr.is_loopback()
        && !addr.is_unspecified()
        && !addr.is_multicast()
        && !addr.is_unique_local()
        && !addr.is_unicast_link_local()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_https_permits_public_https_urls() {
        let allowed = AllowedNetworkOrigins::from_declared([HTTPS_WILDCARD_ORIGIN]);
        assert!(allowed.allows_any_https());
        for raw in [
            "https://cloudflare-dns.com/dns-query?name=example.com&type=A",
            "https://example.com/article",
            "https://example.com:443/article",
            "https://sub.example.co.uk:8443/path?a=1",
            "https://example.com./trailing-dot",
            "https://1.1.1.1/dns-query",
            "https://[2606:4700:4700::1111]/dns-query",
        ] {
            assert!(
                allowed.permits_raw_url(raw),
                "expected wildcard https://* to permit {raw}"
            );
        }
    }

    #[test]
    fn wildcard_https_rejects_http_malformed_credentials_and_wildcards() {
        let allowed = AllowedNetworkOrigins::from_declared([HTTPS_WILDCARD_ORIGIN]);
        for raw in [
            "http://example.com/article",
            "http://1.1.1.1/",
            "ftp://example.com/file",
            "file:///etc/passwd",
            "javascript:alert(1)",
            "wss://example.com/socket",
            "",
            "not-a-url",
            "/relative/path",
            "https://",
            "https://*",
            "https://*:443/",
            "https://*.example.com/",
            "https://user:pass@example.com/path",
            "https://:pass@example.com/path",
            "https://user@example.com/path",
            "https://.example.com/",
            "https://foo..bar.com/",
        ] {
            assert!(
                !allowed.permits_raw_url(raw),
                "expected wildcard https://* to reject {raw}"
            );
        }
    }

    #[test]
    fn wildcard_https_rejects_private_loopback_metadata_and_internal_hosts() {
        let allowed = AllowedNetworkOrigins::from_declared([HTTPS_WILDCARD_ORIGIN]);
        for raw in [
            "https://localhost/admin",
            "https://localhost./admin",
            "https://LOCALHOST:8443/admin",
            "https://sub.localhost/admin",
            "https://service.local/admin",
            "https://metadata.google.internal/computeMetadata/v1/",
            "https://metadata.google.com/computeMetadata/v1/",
            "https://instance-data/latest/",
            "https://redis:6379/",
            "https://app.internal/",
            "https://host.home.arpa/",
            "https://host.lan/",
            "https://host.intranet/",
            "https://host.corp/",
            "https://127.0.0.1/",
            "https://127.1/",
            "https://0x7f000001/",
            "https://2130706433/",
            "https://0.0.0.0/",
            "https://10.0.0.1/",
            "https://172.16.0.1/",
            "https://192.168.1.1/",
            "https://100.64.0.1/",
            "https://169.254.169.254/latest/meta-data/",
            "https://192.0.2.1/",
            "https://224.0.0.1/",
            "https://240.0.0.1/",
            "https://[::1]/",
            "https://[::]/",
            "https://[::ffff:127.0.0.1]/",
            "https://[::ffff:169.254.169.254]/",
            "https://[fc00::1]/",
            "https://[fd12::1]/",
            "https://[fe80::1]/",
            "https://[64:ff9b::169.254.169.254]/",
            "https://[2002:7f00:0001::1]/",
            "https://[2001:db8::1]/",
        ] {
            assert!(
                !allowed.permits_raw_url(raw),
                "expected wildcard https://* to reject non-public target {raw}"
            );
        }
    }

    #[test]
    fn non_https_and_partial_wildcards_never_grant_access() {
        let allowed = AllowedNetworkOrigins::from_declared([
            "http://*",
            "https://*.example.com",
            "https://*:8443",
            "*",
        ]);
        assert!(!allowed.allows_any_https());
        for raw in [
            "http://example.com/",
            "https://example.com/",
            "https://sub.example.com/",
            "https://example.com:8443/",
            "http://*",
            "https://*",
            "https://*.example.com/",
        ] {
            assert!(
                !allowed.permits_raw_url(raw),
                "unsupported wildcard declarations must reject {raw}"
            );
        }
    }

    #[test]
    fn exact_origins_and_mixed_declarations_keep_exact_semantics() {
        let allowed = AllowedNetworkOrigins::from_declared([
            "http://127.0.0.1:45678",
            "https://api.openai.com",
            HTTPS_WILDCARD_ORIGIN,
        ]);
        assert!(allowed.permits_raw_url("http://127.0.0.1:45678/stream"));
        assert!(allowed.permits_raw_url("https://api.openai.com:443/v1"));
        assert!(allowed.permits_raw_url("https://example.com/public"));
        assert!(!allowed.permits_raw_url("http://127.0.0.1:45679/stream"));
        assert!(!allowed.permits_raw_url("https://127.0.0.1:45678/stream"));
        assert!(!allowed.permits_raw_url("http://example.com/public"));
    }

    #[test]
    fn public_ip_classifier_covers_ipv4_and_ipv6_ranges() {
        assert!(is_public_ip("1.1.1.1".parse().unwrap()));
        assert!(is_public_ip("93.184.216.34".parse().unwrap()));
        assert!(is_public_ip("2606:4700:4700::1111".parse().unwrap()));
        assert!(is_public_ip("::ffff:93.184.216.34".parse().unwrap()));

        for private in [
            "0.0.0.0",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "192.168.0.1",
            "192.0.2.1",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "::ffff:169.254.169.254",
            "64:ff9b::10.0.0.1",
            "fc00::1",
            "fe80::1",
            "ff02::1",
            "2001:db8::1",
            "2002:7f00:0001::1",
        ] {
            assert!(
                !is_public_ip(private.parse().unwrap()),
                "expected {private} to be classified as non-public"
            );
        }
    }
}
