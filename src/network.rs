use crate::config::BacnetConfig;
use crate::model::NetworkInterface;
use get_if_addrs::{get_if_addrs, IfAddr};
use std::net::Ipv4Addr;

/// Returns whether an interface is suitable for BACnet/IP discovery binding.
pub fn is_bacnet_discovery_interface(name: &str, addr: Ipv4Addr) -> bool {
    if addr.is_loopback() || addr.is_unspecified() || addr.is_link_local() {
        return false;
    }

    let lower = name.to_ascii_lowercase();
    const EXCLUDED_PREFIXES: &[&str] = &[
        "utun", "ppp", "ipsec", "gif", "stf", "awdl", "llw", "lo", "ap",
    ];
    !EXCLUDED_PREFIXES
        .iter()
        .any(|prefix| lower == *prefix || lower.starts_with(prefix))
}

pub fn ipv4_interfaces() -> Vec<NetworkInterface> {
    let mut interfaces = get_if_addrs()
        .map(|interfaces| {
            interfaces
                .into_iter()
                .filter_map(|interface| match interface.addr {
                    IfAddr::V4(v4) if is_bacnet_discovery_interface(&interface.name, v4.ip) => {
                        Some(NetworkInterface {
                            name: interface.name,
                            addr: v4.ip,
                        })
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    interfaces.sort_by(|left, right| left.name.cmp(&right.name).then(left.addr.cmp(&right.addr)));
    interfaces.dedup_by(|left, right| left.name == right.name && left.addr == right.addr);
    interfaces
}

/// Preferred local IPv4 for poll/scan when the operator has not chosen a bind address.
pub fn resolve_bacnet_bind_address(
    config: &BacnetConfig,
    interfaces: &[NetworkInterface],
) -> Ipv4Addr {
    if let Some(addr) = config.selected_interface {
        return addr;
    }
    if let Some(interface) = interfaces.first() {
        return interface.addr;
    }
    Ipv4Addr::UNSPECIFIED
}

pub fn interface_choices(interfaces: &[NetworkInterface]) -> Vec<Ipv4Addr> {
    let mut choices = interfaces
        .iter()
        .map(|interface| interface.addr)
        .collect::<Vec<_>>();
    choices.sort();
    choices.dedup();
    choices
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BacnetConfig;

    #[test]
    fn filters_bacnet_discovery_interfaces() {
        for (name, addr, expected) in [
            ("utun10", Ipv4Addr::new(10, 7, 0, 2), false),
            ("lo0", Ipv4Addr::new(10, 0, 0, 1), false),
            ("awdl0", Ipv4Addr::new(192, 168, 1, 5), false),
            ("en0", Ipv4Addr::LOCALHOST, false),
            ("en0", Ipv4Addr::UNSPECIFIED, false),
            ("en0", Ipv4Addr::new(169, 254, 1, 1), false),
            ("bridge100", Ipv4Addr::new(192, 168, 139, 3), true),
            ("en0", Ipv4Addr::new(172, 20, 10, 3), true),
        ] {
            assert_eq!(
                is_bacnet_discovery_interface(name, addr),
                expected,
                "{name} {addr}"
            );
        }
    }

    #[test]
    fn resolves_bind_address_and_sorts_deduplicated_choices() {
        let interfaces = vec![
            NetworkInterface {
                name: "b".into(),
                addr: Ipv4Addr::new(192, 168, 1, 5),
            },
            NetworkInterface {
                name: "a".into(),
                addr: Ipv4Addr::new(10, 0, 0, 1),
            },
            NetworkInterface {
                name: "c".into(),
                addr: Ipv4Addr::new(10, 0, 0, 1),
            },
        ];
        assert_eq!(
            interface_choices(&interfaces),
            vec![Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(192, 168, 1, 5)]
        );

        let selected = BacnetConfig {
            selected_interface: Some(Ipv4Addr::new(10, 1, 2, 3)),
            ..BacnetConfig::default()
        };
        assert_eq!(
            resolve_bacnet_bind_address(&selected, &interfaces),
            Ipv4Addr::new(10, 1, 2, 3)
        );
        assert_eq!(
            resolve_bacnet_bind_address(&BacnetConfig::default(), &interfaces),
            Ipv4Addr::new(192, 168, 1, 5)
        );
        assert_eq!(
            resolve_bacnet_bind_address(&BacnetConfig::default(), &[]),
            Ipv4Addr::UNSPECIFIED
        );
    }
}
