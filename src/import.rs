use crate::model::{PointConfig, PointIdentity};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeImportResult {
    pub points: Vec<PointConfig>,
    pub added: usize,
    pub updated: usize,
}

pub fn merge_imported_points(
    existing: &[PointConfig],
    imported: &[PointConfig],
) -> MergeImportResult {
    let mut points = existing.to_vec();
    let mut index_by_id = HashMap::<PointIdentity, usize>::new();
    for (index, point) in points.iter().enumerate() {
        index_by_id.insert(PointIdentity::from_point(point), index);
    }

    let mut added = 0;
    let mut updated = 0;
    for point in imported {
        let identity = PointIdentity::from_point(point);
        if let Some(&index) = index_by_id.get(&identity) {
            let existing_point = &mut points[index];
            let mut changed = false;
            if !point.tag_path.trim().is_empty() && existing_point.tag_path != point.tag_path {
                existing_point.tag_path = point.tag_path.clone();
                changed = true;
            }
            if !point.device_label.trim().is_empty()
                && existing_point.device_label != point.device_label
            {
                existing_point.device_label = point.device_label.clone();
                changed = true;
            }
            if changed {
                updated += 1;
            }
        } else {
            index_by_id.insert(identity, points.len());
            points.push(point.clone());
            added += 1;
        }
    }

    MergeImportResult {
        points,
        added,
        updated,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_adds_updates_and_preserves_existing_when_imported_fields_are_blank_or_same() {
        let existing = vec![PointConfig {
            device_instance: 1001,
            object_instance: 1,
            tag_path: "old/path".into(),
            device_label: "Existing".into(),
            ..PointConfig::default()
        }];
        let imported = vec![
            PointConfig {
                device_instance: 1001,
                object_instance: 1,
                tag_path: "AHU-1/SupplyAirTemp".into(),
                device_label: "AHU-1".into(),
                ..PointConfig::default()
            },
            PointConfig {
                device_instance: 1001,
                object_type: "binary_value".into(),
                object_instance: 2,
                tag_path: "AHU-1/FanStatus".into(),
                ..PointConfig::default()
            },
        ];

        let first = merge_imported_points(&existing, &imported);
        assert_eq!((first.added, first.updated, first.points.len()), (1, 1, 2));
        assert_eq!(first.points[0].tag_path, "AHU-1/SupplyAirTemp");
        assert_eq!(first.points[0].device_label, "AHU-1");

        // Re-importing with blank metadata or identical values must not clobber or count as updated.
        let noop_import = vec![PointConfig {
            device_instance: 1001,
            object_instance: 1,
            tag_path: "   ".into(),
            device_label: String::new(),
            ..PointConfig::default()
        }];
        let second = merge_imported_points(&first.points, &noop_import);
        assert_eq!((second.added, second.updated), (0, 0));
        assert_eq!(second.points[0].tag_path, "AHU-1/SupplyAirTemp");
    }
}
