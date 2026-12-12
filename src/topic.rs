use crate::config::MqttConfig;
use crate::model::PointConfig;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicError {
    Empty,
    Wildcard,
}

impl std::fmt::Display for TopicError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => formatter.write_str("MQTT publish topic cannot be empty"),
            Self::Wildcard => formatter.write_str("MQTT publish topic cannot contain # or +"),
        }
    }
}

impl std::error::Error for TopicError {}

pub fn telemetry_topic(config: &MqttConfig, point: &PointConfig) -> String {
    let tag_path = if point.tag_path.trim().is_empty() {
        default_tag_path(point)
    } else {
        point.tag_path.clone()
    };
    join_topic(&[&normalize_prefix(&config.topic_prefix), &tag_path])
}

pub fn default_tag_path(point: &PointConfig) -> String {
    let device = if point.device_label.trim().is_empty() {
        format!("device_{}", point.device_instance)
    } else {
        point.device_label.clone()
    };
    format!(
        "{}/{}_{}/{}",
        sanitize_segment(&device),
        sanitize_segment(&point.object_type),
        point.object_instance,
        sanitize_segment(&point.property)
    )
}

pub fn validate_publish_topic(topic: &str) -> Result<(), TopicError> {
    let trimmed = topic.trim();
    if trimmed.is_empty() {
        return Err(TopicError::Empty);
    }
    if trimmed.contains('#') || trimmed.contains('+') {
        return Err(TopicError::Wildcard);
    }
    Ok(())
}

pub fn normalize_prefix(prefix: &str) -> String {
    prefix
        .trim()
        .trim_end_matches('#')
        .trim_matches('/')
        .split('/')
        .filter(|segment| !segment.trim().is_empty())
        .map(sanitize_segment)
        .collect::<Vec<_>>()
        .join("/")
}

fn join_topic(parts: &[&str]) -> String {
    parts
        .iter()
        .flat_map(|part| part.split('/'))
        .filter(|segment| !segment.trim().is_empty())
        .map(sanitize_segment)
        .collect::<Vec<_>>()
        .join("/")
}

pub fn sanitize_segment(value: &str) -> String {
    let mut sanitized = value
        .trim()
        .chars()
        .map(|character| match character {
            '/' | '#' | '+' | ' ' | '\t' | '\n' | '\r' => '_',
            character if character.is_control() => '_',
            character => character,
        })
        .collect::<String>();

    while sanitized.contains("__") {
        sanitized = sanitized.replace("__", "_");
    }
    sanitized.trim_matches('_').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MqttConfig;

    #[test]
    fn generates_sanitized_topics_for_default_labeled_and_custom_paths() {
        assert_eq!(normalize_prefix("Netix/NC-9/#"), "Netix/NC-9");
        assert_eq!(normalize_prefix("/Netix//Site/"), "Netix/Site");
        assert_eq!(sanitize_segment("  A/B#C+D\x07  "), "A_B_C_D");

        let config = MqttConfig {
            topic_prefix: "Netix/NC-9/#".into(),
            ..MqttConfig::default()
        };
        let mut point = PointConfig {
            device_instance: 100,
            object_type: "analog input".into(),
            object_instance: 2,
            ..PointConfig::default()
        };
        assert_eq!(
            telemetry_topic(&config, &point),
            "Netix/NC-9/device_100/analog_input_2/present_value"
        );

        point.device_label = "Jace Neo".into();
        assert_eq!(
            telemetry_topic(&config, &point),
            "Netix/NC-9/Jace_Neo/analog_input_2/present_value"
        );

        point.tag_path = "AHU1/Supply Temp".into();
        assert_eq!(
            telemetry_topic(&config, &point),
            "Netix/NC-9/AHU1/Supply_Temp"
        );
    }

    #[test]
    fn publish_topic_validation_rejects_empty_and_wildcards() {
        assert!(validate_publish_topic("Netix/Site/AHU1/temp").is_ok());
        for (topic, expected) in [
            ("", TopicError::Empty),
            ("   ", TopicError::Empty),
            ("Netix/Site/#", TopicError::Wildcard),
            ("Netix/+/temp", TopicError::Wildcard),
        ] {
            let err = validate_publish_topic(topic).unwrap_err();
            assert_eq!(err, expected);
            assert!(!err.to_string().is_empty());
        }
    }
}
