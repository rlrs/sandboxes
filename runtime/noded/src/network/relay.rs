//! Host-owned relay routing and nftables policy rules.
//!
//! Direct port of `sandboxes/relay_network.py` and the relay management logic
//! formerly in `sandboxes/direct_network.py`, so standalone `ucloud-noded`
//! enforces `SandboxNetworkPolicy.relay_only("<name>")` natively without any
//! Python worker daemon.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Lease, NetworkError, fail};

pub const RELAY_TABLE: &str = "ucloud_relay";
pub const RELAY_FORWARD_MARK_U32: u32 = 0x0100_0000;
pub const SANDBOX_NETWORK: &str = "100.96.0.0/16";
pub const DEFAULT_RESOLVE_INTERVAL: Duration = Duration::from_secs(30);

const RELAY_MAPS: [(&str, &str); 4] = [
    ("guard_by_iif", "guard"),
    ("nat_by_iif", "nat"),
    ("egress_by_iif", "egress"),
    ("ingress_by_oif", "ingress"),
];

/// A configured named network relay endpoint (`CreateConfig.network_relays`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct NetworkRelay {
    pub name: String,
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub virtual_ip: Option<String>,
}

impl NetworkRelay {
    /// Stable virtual IPv4 address for this relay (matches `NetworkRelay.virtual_ip`).
    pub fn virtual_ip(&self) -> Ipv4Addr {
        if let Some(raw) = &self.virtual_ip {
            if let Ok(ip) = raw.parse::<Ipv4Addr>() {
                return ip;
            }
        }
        if let Ok(ip) = self.host.parse::<Ipv4Addr>() {
            return ip;
        }
        // RFC 2544 benchmarking space (198.18.0.0/15): matches Python sha256 slot.
        let digest = Sha256::digest(self.name.as_bytes());
        let slot = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
        let base = u32::from(Ipv4Addr::new(198, 18, 0, 0));
        Ipv4Addr::from(base + (slot % 131_070) + 1)
    }

    pub fn is_dynamic(&self) -> bool {
        self.host.parse::<Ipv4Addr>().is_err()
    }
}

/// Network egress policy for a single sandbox generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayPolicy {
    pub egress: String,
    pub relay: Option<String>,
}

impl RelayPolicy {
    pub fn direct() -> Self {
        Self { egress: "direct".to_string(), relay: None }
    }

    pub fn relay(name: impl Into<String>) -> Self {
        Self { egress: "relay".to_string(), relay: Some(name.into()) }
    }

    pub fn from_parts(egress: &str, relay: Option<&str>) -> Self {
        if egress == "relay" {
            Self { egress: "relay".to_string(), relay: relay.map(str::to_string) }
        } else {
            Self::direct()
        }
    }

    pub fn is_relay(&self) -> bool {
        self.egress == "relay"
    }

    pub fn relay_name(&self) -> Option<&str> {
        if self.is_relay() { self.relay.as_deref() } else { None }
    }

    pub fn to_json(&self) -> Value {
        if let Some(name) = self.relay_name() {
            json!({"egress": "relay", "relay": name})
        } else {
            json!({"egress": "direct"})
        }
    }

    pub fn from_json(raw: Option<&Value>) -> Result<Self, NetworkError> {
        let Some(value) = raw else {
            return Ok(Self::direct());
        };
        let Some(map) = value.as_object() else {
            return Err(fail("direct network policy state is invalid"));
        };
        let egress = map.get("egress").and_then(Value::as_str).unwrap_or("direct");
        match egress {
            "direct" => Ok(Self::direct()),
            "relay" => {
                let Some(relay) = map.get("relay").and_then(Value::as_str).filter(|s| !s.is_empty()) else {
                    return Err(fail("direct network policy state is invalid"));
                };
                Ok(Self::relay(relay))
            }
            _ => Err(fail("direct network policy state is invalid")),
        }
    }
}

/// Validate, deduplicate, and lexicographically sort relay IPv4 addresses
/// (matches `sandboxes.relay_network.relay_ipv4_addresses`).
pub fn relay_ipv4_addresses(addresses: &[String]) -> Result<Vec<String>, NetworkError> {
    let mut unique = BTreeSet::new();
    for raw in addresses {
        let ip: Ipv4Addr = raw.parse().map_err(|_| fail("relay must resolve to a remote unicast IPv4 endpoint"))?;
        let octets = ip.octets();
        if ip.is_loopback()
            || ip.is_link_local()
            || ip.is_multicast()
            || ip.is_unspecified()
            || octets[0] >= 240
        {
            return Err(fail("relay must resolve to a remote unicast IPv4 endpoint"));
        }
        if octets[0] == 100 && octets[1] == 96 {
            return Err(fail("relay cannot resolve to a sandbox network address"));
        }
        unique.insert(ip.to_string());
    }
    Ok(unique.into_iter().collect())
}

/// Compute `/etc/hosts` entries for a sandbox policy (matches `relay_network.relay_hosts`).
pub fn relay_hosts_for_policy(
    relays: &BTreeMap<String, NetworkRelay>,
    policy: &RelayPolicy,
) -> Result<BTreeMap<String, String>, NetworkError> {
    if !policy.is_relay() {
        let mut hosts = BTreeMap::new();
        for relay in relays.values() {
            let vip = relay.virtual_ip().to_string();
            if vip != relay.host {
                hosts.insert(relay.host.clone(), vip);
            }
        }
        return Ok(hosts);
    }
    let name = policy
        .relay_name()
        .ok_or_else(|| NetworkError::Config("network_policy.relay must be a valid relay name".into()))?;
    let relay = relays
        .get(name)
        .ok_or_else(|| NetworkError::Config(format!("network relay '{name}' is not configured on this node")))?;
    let mut hosts = BTreeMap::new();
    hosts.insert(relay.host.clone(), relay.virtual_ip().to_string());
    Ok(hosts)
}

/// Replace the shared `inet ucloud_relay` table skeleton (matches `relay_table_rules`).
pub fn relay_table_rules() -> String {
    let t = RELAY_TABLE;
    let mut out = format!("add table inet {t}\ndelete table inet {t}\ntable inet {t} {{\n");
    out.push_str(" set relay_interfaces { type ifname; }\n");
    out.push_str(" set relay_iface_guests { type ifname . ipv4_addr; }\n");
    for (name, _) in RELAY_MAPS {
        out.push_str(&format!(" map {name} {{ type ifname : verdict; }}\n"));
    }
    out.push_str(" chain guard {\n  type filter hook prerouting priority -150; policy accept;\n");
    out.push_str("  iifname vmap @guard_by_iif\n }\n");
    out.push_str(" chain destination {\n  type nat hook prerouting priority -110; policy accept;\n");
    out.push_str("  iifname vmap @nat_by_iif\n  jump bridge_nat\n }\n");
    out.push_str(" chain bridge_nat {\n }\n");
    out.push_str(" chain local {\n  type filter hook input priority -150; policy accept;\n");
    out.push_str("  iifname @relay_interfaces drop\n }\n");
    out.push_str(" chain transit {\n  type filter hook forward priority -150; policy accept;\n");
    out.push_str("  iifname vmap @egress_by_iif\n");
    out.push_str("  oifname vmap @ingress_by_oif\n");
    out.push_str("  jump bridge_forward\n }\n");
    out.push_str(" chain bridge_forward {\n }\n");
    out.push_str(" chain host_output {\n  type filter hook output priority -150; policy accept;\n");
    out.push_str("  oifname @relay_interfaces drop\n }\n");
    out.push_str("}\n");
    out
}

/// Replace the shared bridge chains so direct-egress sandboxes can also reach
/// configured relays (matches `relay_bridge_rules`).
pub fn relay_bridge_rules(
    relays: &BTreeMap<String, NetworkRelay>,
    resolved: &BTreeMap<String, Vec<String>>,
) -> Result<String, NetworkError> {
    let t = RELAY_TABLE;
    let mut out = format!("flush chain inet {t} bridge_nat\nflush chain inet {t} bridge_forward\n");
    for (name, relay) in relays {
        let port = relay.port;
        let vip = relay.virtual_ip().to_string();
        if vip == relay.host {
            out.push_str(&format!(
                "add rule inet {t} bridge_forward ip saddr {SANDBOX_NETWORK} \
                 ip daddr {} tcp dport {port} meta mark set meta mark or {RELAY_FORWARD_MARK_U32:#x} accept\n",
                relay.host
            ));
            continue;
        }
        let raw = resolved.get(name).map(Vec::as_slice).unwrap_or(&[]);
        let addresses = relay_ipv4_addresses(raw)?;
        if addresses.is_empty() {
            continue;
        }
        out.push_str(&format!(
            "add rule inet {t} bridge_nat ip saddr {SANDBOX_NETWORK} \
             ip daddr {vip} tcp dport {port} dnat ip to {}:{port}\n\
             add rule inet {t} bridge_forward ip saddr {SANDBOX_NETWORK} \
             ct original ip daddr {vip} ip daddr {{ {} }} \
             tcp dport {port} meta mark set meta mark or {RELAY_FORWARD_MARK_U32:#x} accept\n",
            addresses[0],
            addresses.join(", ")
        ));
    }
    Ok(out)
}

fn relay_chain_ident(relay_name: &str) -> String {
    relay_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

pub(crate) fn relay_shared_chain(relay_name: &str, kind: &str) -> String {
    format!("r_{}_{kind}", relay_chain_ident(relay_name))
}

fn relay_elements(lease: &Lease, relay_name: &str, verb: &str) -> String {
    let t = RELAY_TABLE;
    let interface = &lease.host_interface;
    let guest = lease.guest_ip;
    let mut out = format!(
        "{verb} element inet {t} relay_interfaces {{ \"{interface}\" }}\n\
         {verb} element inet {t} relay_iface_guests {{ \"{interface}\" . {guest} }}\n"
    );
    for (name, kind) in RELAY_MAPS {
        let value = if verb == "add" {
            format!(" : jump {}", relay_shared_chain(relay_name, kind))
        } else {
            String::new()
        };
        out.push_str(&format!("{verb} element inet {t} {name} {{ \"{interface}\"{value} }}\n"));
    }
    out
}

/// Idempotent nft statements replacing the 4 shared chains for one relay name (O(1) chains).
pub fn relay_shared_rules(
    relay: &NetworkRelay,
    addresses: &[String],
) -> Result<String, NetworkError> {
    let t = RELAY_TABLE;
    let resolved = relay_ipv4_addresses(addresses)?;
    let targets = resolved.join(", ");
    let port = relay.port;
    let vip = relay.virtual_ip();

    let (guard, nat, egress, ingress): (Vec<String>, Vec<String>, Vec<String>, Vec<String>) = if !resolved.is_empty() {
        (
            vec![
                format!("iifname . ip saddr @relay_iface_guests ip daddr {vip} tcp dport {port} accept"),
                "drop".to_string(),
            ],
            vec![format!("ip daddr {vip} tcp dport {port} dnat ip to {}:{port}", resolved[0])],
            vec![
                format!(
                    "iifname . ip saddr @relay_iface_guests ip daddr {{ {targets} }} tcp dport {port} \
                     meta mark set meta mark or {RELAY_FORWARD_MARK_U32:#x} accept"
                ),
                "drop".to_string(),
            ],
            vec![
                format!("ip saddr {{ {targets} }} tcp sport {port} ct state established accept"),
                "drop".to_string(),
            ],
        )
    } else {
        (
            vec!["drop".to_string()],
            Vec::new(),
            vec!["drop".to_string()],
            vec!["drop".to_string()],
        )
    };

    let mut script = String::new();
    for (kind, rules) in [
        ("guard", &guard),
        ("nat", &nat),
        ("egress", &egress),
        ("ingress", &ingress),
    ] {
        let chain = relay_shared_chain(&relay.name, kind);
        script.push_str(&format!("add chain inet {t} {chain}\nflush chain inet {t} {chain}\n"));
        for rule in rules {
            script.push_str(&format!("add rule inet {t} {chain} {rule}\n"));
        }
    }
    Ok(script)
}

/// Idempotent nft statements binding one sandbox interface + guest IP to its relay's shared chains.
pub fn relay_sandbox_bind(lease: &Lease, relay_name: &str) -> String {
    relay_elements(lease, relay_name, "add")
}

/// Idempotent nft statements replacing shared relay chains and binding one sandbox.
pub fn relay_policy_rules(
    lease: &Lease,
    relay: &NetworkRelay,
    addresses: &[String],
) -> Result<String, NetworkError> {
    let mut script = relay_shared_rules(relay, addresses)?;
    script.push_str(&relay_sandbox_bind(lease, &relay.name));
    Ok(script)
}

/// Idempotent nft statements removing one sandbox's set/map entries (O(1), no per-sandbox chains).
pub fn relay_policy_removal(lease: &Lease, relay_name: &str) -> String {
    let mut script = relay_elements(lease, relay_name, "add");
    script.push_str(&relay_elements(lease, relay_name, "delete"));
    script
}

/// Probe script verifying kernel/userspace `nft` support before advertising relays.
pub fn relay_probe_script(pid: u32) -> String {
    let probe = format!("ucloud_relay_probe_{pid}");
    format!(
        "add table inet {probe}\n\
         add chain inet {probe} nat {{ type nat hook prerouting priority -110; }}\n\
         add set inet {probe} s {{ type ifname . ipv4_addr; }}\n\
         add map inet {probe} m {{ type ifname : verdict; }}\n\
         delete table inet {probe}\n"
    )
}

/// Abstraction over `nft -f -` for unit tests.
pub trait NftRunner: Send + Sync {
    fn apply(&self, script: &str) -> Result<(), NetworkError>;
}

/// Production runner invoking `nft -f -`.
pub struct SystemNftRunner;

impl NftRunner for SystemNftRunner {
    fn apply(&self, script: &str) -> Result<(), NetworkError> {
        let mut child = Command::new("nft")
            .args(["-f", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| fail(format!("relay firewall transaction failed: {error}")))?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(script.as_bytes());
        }
        let output = child
            .wait_with_output()
            .map_err(|error| fail(format!("relay firewall transaction failed: {error}")))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(fail(format!("relay firewall transaction failed: {}", stderr.trim())));
        }
        Ok(())
    }
}

/// Abstraction over DNS IPv4 resolution for unit tests.
pub trait HostResolver: Send + Sync {
    fn resolve_ipv4(&self, host: &str) -> Result<Vec<Ipv4Addr>, NetworkError>;
}

/// Production resolver using libc `getaddrinfo` via `ToSocketAddrs`.
pub struct SystemHostResolver;

impl HostResolver for SystemHostResolver {
    fn resolve_ipv4(&self, host: &str) -> Result<Vec<Ipv4Addr>, NetworkError> {
        let addrs = (host, 0u16)
            .to_socket_addrs()
            .map_err(|error| fail(format!("failed to resolve relay host {host}: {error}")))?;
        let mut out = Vec::new();
        for addr in addrs {
            if let SocketAddr::V4(v4) = addr {
                out.push(*v4.ip());
            }
        }
        Ok(out)
    }
}

/// Mutable in-memory nftables synchronization state protected by a mutex.
#[derive(Default)]
pub(super) struct RelayFirewallState {
    pub resolution: BTreeMap<String, (Instant, Vec<String>)>,
    pub applied_relays: BTreeMap<String, String>,
    pub applied: BTreeMap<u32, String>,
    pub bridge_applied: String,
    pub table_ready: bool,
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn sample_lease(slot: u32) -> Lease {
        let host = u32::from(Ipv4Addr::new(100, 96, 0, 0)) + slot * 2;
        Lease {
            sandbox_id: "sb-1".to_string(),
            sandbox_generation: 1,
            slot,
            namespace: "ucloud-0123456789abcdef0123".to_string(),
            namespace_path: PathBuf::from("/run/netns/ucloud-0123456789abcdef0123"),
            host_interface: format!("us{slot}h"),
            host_ip: Ipv4Addr::from(host),
            guest_ip: Ipv4Addr::from(host + 1),
        }
    }

    #[test]
    fn relay_ipv4_rejects_forbidden_ranges() {
        assert_eq!(
            relay_ipv4_addresses(&["10.42.0.2".into(), "10.42.0.2".into(), "10.42.0.10".into()]).unwrap(),
            vec!["10.42.0.10".to_string(), "10.42.0.2".to_string()]
        );
        for bad in ["127.0.0.1", "169.254.1.1", "224.0.0.1", "0.0.0.0", "240.0.0.1", "255.255.255.255", "100.96.0.3"] {
            assert!(relay_ipv4_addresses(&[bad.into()]).is_err(), "should reject {bad}");
        }
    }

    #[test]
    fn dns_relay_virtual_ip_matches_rfc2544_hash() {
        let relay = NetworkRelay {
            name: "default".into(),
            host: "relay.example.internal".into(),
            port: 8092,
            virtual_ip: None,
        };
        let vip = relay.virtual_ip();
        assert_eq!(vip.octets()[0], 198);
        assert!(vip.octets()[1] == 18 || vip.octets()[1] == 19);
    }

    #[test]
    fn literal_relay_policy_rules_and_removal_shape() {
        let lease = sample_lease(7);
        let relay = NetworkRelay {
            name: "default".into(),
            host: "10.42.0.2".into(),
            port: 8092,
            virtual_ip: None,
        };
        let rules = relay_policy_rules(&lease, &relay, &["10.42.0.2".into()]).unwrap();
        assert!(rules.contains("add chain inet ucloud_relay r_default_guard\nflush chain inet ucloud_relay r_default_guard\n"));
        assert!(rules.contains("iifname . ip saddr @relay_iface_guests ip daddr 10.42.0.2 tcp dport 8092 accept"));
        assert!(rules.contains("meta mark set meta mark or 0x1000000 accept"));
        assert!(rules.contains("add element inet ucloud_relay relay_iface_guests { \"us7h\" . 100.96.0.15 }"));
        assert!(rules.contains("add element inet ucloud_relay guard_by_iif { \"us7h\" : jump r_default_guard }"));

        let removal = relay_policy_removal(&lease, "default");
        assert!(removal.contains("delete element inet ucloud_relay relay_interfaces { \"us7h\" }"));
        assert!(removal.contains("delete element inet ucloud_relay relay_iface_guests { \"us7h\" . 100.96.0.15 }"));
        assert!(!removal.contains("delete chain"));
    }

    #[test]
    fn empty_addresses_installs_drop_only_rules() {
        let lease = sample_lease(3);
        let relay = NetworkRelay {
            name: "default".into(),
            host: "relay.example.internal".into(),
            port: 8092,
            virtual_ip: None,
        };
        let rules = relay_policy_rules(&lease, &relay, &[]).unwrap();
        assert!(rules.contains("add rule inet ucloud_relay r_default_guard drop\n"));
        assert!(rules.contains("add rule inet ucloud_relay r_default_egress drop\n"));
        assert!(rules.contains("add rule inet ucloud_relay r_default_ingress drop\n"));
        assert!(!rules.contains("dnat ip to"));
    }

    #[test]
    fn relay_hosts_matches_python_contract() {
        let mut relays = BTreeMap::new();
        relays.insert(
            "default".into(),
            NetworkRelay { name: "default".into(), host: "10.42.0.2".into(), port: 8092, virtual_ip: None },
        );
        relays.insert(
            "dns".into(),
            NetworkRelay {
                name: "dns".into(),
                host: "relay.example.internal".into(),
                port: 8092,
                virtual_ip: Some("198.18.0.42".into()),
            },
        );
        // Direct egress gets only DNS-named relays.
        let direct = relay_hosts_for_policy(&relays, &RelayPolicy::direct()).unwrap();
        assert_eq!(direct.len(), 1);
        assert_eq!(direct.get("relay.example.internal").map(String::as_str), Some("198.18.0.42"));
        // Relay egress gets only its own relay (even if literal IP).
        let def = relay_hosts_for_policy(&relays, &RelayPolicy::relay("default")).unwrap();
        assert_eq!(def.len(), 1);
        assert_eq!(def.get("10.42.0.2").map(String::as_str), Some("10.42.0.2"));
        // Unknown relay fails with Config error.
        assert!(matches!(
            relay_hosts_for_policy(&relays, &RelayPolicy::relay("unknown")),
            Err(NetworkError::Config(_))
        ));
    }
}
