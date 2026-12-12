//! Default BACnet points aligned with `bacnet-simulator/config.yaml`; device IDs follow its `id_policy` formula.
use crate::model::PointConfig;

pub fn simulator_points() -> Vec<PointConfig> {
    vec![
        PointConfig {
            enabled: true,
            device_instance: 10700,
            device_label: "AHU-L-001".to_string(),
            object_type: "analog_input".to_string(),
            object_instance: 1,
            property: "present_value".to_string(),
            tag_path: "AHU-L-001/SupplyAirTemp".to_string(),
            poll_interval_secs: 10,
        },
        PointConfig {
            enabled: true,
            device_instance: 10700,
            device_label: "AHU-L-001".to_string(),
            object_type: "analog_input".to_string(),
            object_instance: 2,
            property: "present_value".to_string(),
            tag_path: "AHU-L-001/ReturnAirTemp".to_string(),
            poll_interval_secs: 10,
        },
        PointConfig {
            enabled: true,
            device_instance: 10700,
            device_label: "AHU-L-001".to_string(),
            object_type: "binary_input".to_string(),
            object_instance: 1,
            property: "present_value".to_string(),
            tag_path: "AHU-L-001/SupplyFanStatus".to_string(),
            poll_interval_secs: 10,
        },
        PointConfig {
            enabled: true,
            device_instance: 10900,
            device_label: "VAV-OFC-001".to_string(),
            object_type: "analog_input".to_string(),
            object_instance: 1,
            property: "present_value".to_string(),
            tag_path: "VAV-OFC-001/RoomTemp".to_string(),
            poll_interval_secs: 10,
        },
        PointConfig {
            enabled: true,
            device_instance: 10900,
            device_label: "VAV-OFC-001".to_string(),
            object_type: "analog_output".to_string(),
            object_instance: 1,
            property: "present_value".to_string(),
            tag_path: "VAV-OFC-001/DamperPosition".to_string(),
            poll_interval_secs: 10,
        },
        PointConfig {
            enabled: true,
            device_instance: 10600,
            device_label: "PLANT-MTR-001".to_string(),
            object_type: "analog_input".to_string(),
            object_instance: 1,
            property: "present_value".to_string(),
            tag_path: "PLANT-MTR-001/ActivePower".to_string(),
            poll_interval_secs: 10,
        },
        PointConfig {
            enabled: true,
            device_instance: 10600,
            device_label: "PLANT-MTR-001".to_string(),
            object_type: "analog_input".to_string(),
            object_instance: 9,
            property: "present_value".to_string(),
            tag_path: "PLANT-MTR-001/TotalEnergy".to_string(),
            poll_interval_secs: 10,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;
    use crate::model::PointIdentity;
    use crate::value::{object_type_from_text, property_identifier_from_text};
    use std::collections::HashSet;

    #[test]
    fn simulator_points_pass_config_validation_and_resolve_identifiers() {
        let points = simulator_points();
        assert!(!points.is_empty());

        let mut identities = HashSet::new();
        for point in &points {
            assert!(point.enabled, "seed point {} disabled", point.tag_path);
            assert!(
                identities.insert(PointIdentity::from_point(point)),
                "duplicate seed point identity for {}",
                point.tag_path
            );
            assert!(object_type_from_text(&point.object_type).is_some());
            assert!(property_identifier_from_text(&point.property).is_some());
        }

        let config = AppConfig {
            points,
            ..AppConfig::default()
        };
        assert_eq!(config.validate(), Ok(()));
    }
}
