use bacnet_client::client::BACnetClient;
use bacnet_encoding::apdu::{
    self, encode_apdu, Apdu, ComplexAck, ConfirmedRequest,
    UnconfirmedRequest as UnconfirmedRequestPdu,
};
use bacnet_network::layer::{NetworkLayer, ReceivedApdu};
use bacnet_republisher::bacnet::{
    collect_discovered_devices, poll_points_once_with_client, scan_device_objects_with_client,
};
use bacnet_republisher::config::MqttConfig;
use bacnet_republisher::model::{PointConfig, TelemetryValue};
use bacnet_services::read_property::{ReadPropertyACK, ReadPropertyRequest};
use bacnet_services::rpm::{
    ReadAccessResult, ReadPropertyMultipleACK, ReadPropertyMultipleRequest, ReadResultElement,
};
use bacnet_services::who_is::IAmRequest;
use bacnet_transport::bip::BipTransport;
use bacnet_types::enums::{
    ConfirmedServiceChoice, NetworkPriority, ObjectType, PropertyIdentifier, Segmentation,
    UnconfirmedServiceChoice,
};
use bacnet_types::primitives::ObjectIdentifier;
use bytes::{Bytes, BytesMut};
use std::net::Ipv4Addr;
use std::sync::atomic::AtomicBool;
use tokio::sync::mpsc::Receiver;
use tokio::time::{sleep, timeout, Duration};

const DEVICE_INSTANCE: u32 = 5678;

struct MockServer {
    net: NetworkLayer<BipTransport>,
    rx: Receiver<ReceivedApdu>,
}

impl MockServer {
    async fn start_pair(apdu_timeout_ms: u64) -> (BACnetClient<BipTransport>, Self) {
        let client = BACnetClient::bip_builder()
            .interface(Ipv4Addr::LOCALHOST)
            .port(0)
            .apdu_timeout_ms(apdu_timeout_ms)
            .build()
            .await
            .unwrap();
        let mut net = NetworkLayer::new(BipTransport::new(
            Ipv4Addr::LOCALHOST,
            0,
            Ipv4Addr::BROADCAST,
        ));
        let rx = net.start().await.unwrap();
        let mut server = Self { net, rx };
        server.send_i_am(client.local_mac(), DEVICE_INSTANCE).await;
        timeout(Duration::from_millis(500), async {
            while client.get_device(DEVICE_INSTANCE).await.is_none() {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("client should cache I-Am device");
        (client, server)
    }

    async fn send_pdu(&mut self, dest: &[u8], pdu: Apdu) {
        let mut buf = BytesMut::new();
        encode_apdu(&mut buf, &pdu).unwrap();
        self.net
            .send_apdu(&buf, dest, false, NetworkPriority::NORMAL)
            .await
            .unwrap();
    }

    async fn send_i_am(&mut self, dest: &[u8], instance: u32) {
        let mut body = BytesMut::new();
        IAmRequest {
            object_identifier: ObjectIdentifier::new(ObjectType::DEVICE, instance).unwrap(),
            max_apdu_length: 1476,
            segmentation_supported: Segmentation::NONE,
            vendor_id: 42,
        }
        .encode(&mut body);
        self.send_pdu(
            dest,
            Apdu::UnconfirmedRequest(UnconfirmedRequestPdu {
                service_choice: UnconfirmedServiceChoice::I_AM,
                service_request: Bytes::from(body.to_vec()),
            }),
        )
        .await;
    }

    async fn recv_confirmed(&mut self) -> (Vec<u8>, ConfirmedRequest) {
        let received = timeout(Duration::from_secs(2), self.rx.recv())
            .await
            .unwrap()
            .unwrap();
        let Apdu::ConfirmedRequest(req) = apdu::decode_apdu(received.apdu).unwrap() else {
            panic!("expected confirmed request");
        };
        (received.source_mac.to_vec(), req)
    }

    async fn send_ack(
        &mut self,
        dest: &[u8],
        invoke_id: u8,
        choice: ConfirmedServiceChoice,
        body: BytesMut,
    ) {
        self.send_pdu(
            dest,
            Apdu::ComplexAck(ComplexAck {
                segmented: false,
                more_follows: false,
                invoke_id,
                sequence_number: None,
                proposed_window_size: None,
                service_choice: choice,
                service_ack: Bytes::from(body.to_vec()),
            }),
        )
        .await;
    }

    async fn send_rp_ack(&mut self, dest: &[u8], id: u8, req: ReadPropertyRequest, value: Vec<u8>) {
        let mut body = BytesMut::new();
        ReadPropertyACK {
            object_identifier: req.object_identifier,
            property_identifier: req.property_identifier,
            property_array_index: req.property_array_index,
            property_value: value,
        }
        .encode(&mut body);
        self.send_ack(dest, id, ConfirmedServiceChoice::READ_PROPERTY, body)
            .await;
    }

    async fn send_rpm_ack(&mut self, dest: &[u8], id: u8) {
        let mut body = BytesMut::new();
        ReadPropertyMultipleACK {
            list_of_read_access_results: vec![ReadAccessResult {
                object_identifier: ObjectIdentifier::new(ObjectType::ANALOG_INPUT, 1).unwrap(),
                list_of_results: vec![ReadResultElement {
                    property_identifier: PropertyIdentifier::PRESENT_VALUE,
                    property_array_index: None,
                    property_value: Some(real(72.0)),
                    error: None,
                }],
            }],
        }
        .encode(&mut body);
        self.send_ack(
            dest,
            id,
            ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE,
            body,
        )
        .await;
    }

    async fn stop(mut self) {
        self.net.stop().await.unwrap();
    }
}

#[tokio::test]
async fn collects_discovered_device_from_iam() {
    let (mut client, server) = MockServer::start_pair(500).await;

    let devices = collect_discovered_devices(&client).await;
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].instance, DEVICE_INSTANCE);
    assert_eq!(devices[0].vendor_id, 42);

    server.stop().await;
    client.stop().await.unwrap();
}

#[tokio::test]
async fn scans_object_metadata_best_effort() {
    let (mut client, mut server) = MockServer::start_pair(500).await;
    let task = tokio::spawn(async move {
        for _ in 0..6 {
            let (mac, req) = server.recv_confirmed().await;
            assert_eq!(req.service_choice, ConfirmedServiceChoice::READ_PROPERTY);
            let rp = ReadPropertyRequest::decode(&req.service_request).unwrap();
            let value = read_property_value(&rp);
            server.send_rp_ack(&mac, req.invoke_id, rp, value).await;
        }
        server.stop().await;
    });

    let objects = scan_device_objects_with_client(&client, DEVICE_INSTANCE, 8)
        .await
        .unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].object_type, "analog_input");
    assert_eq!(objects[0].object_instance, 1);
    assert_eq!(objects[0].object_name.as_deref(), Some("Supply Temp"));
    assert_eq!(
        objects[0].description.as_deref(),
        Some("AHU supply temperature")
    );
    assert_eq!(objects[0].units.as_deref(), Some("62"));
    assert_eq!(objects[0].present_value, Some(TelemetryValue::Number(72.0)));

    task.await.unwrap();
    client.stop().await.unwrap();
}

#[tokio::test]
async fn polls_present_value_with_rpm_skips_disabled_and_honors_cancel() {
    let (mut client, mut server) = MockServer::start_pair(500).await;
    let task = tokio::spawn(async move {
        let (mac, req) = server.recv_confirmed().await;
        assert_eq!(
            req.service_choice,
            ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE
        );
        let rpm = ReadPropertyMultipleRequest::decode(&req.service_request).unwrap();
        assert_eq!(rpm.list_of_read_access_specs.len(), 1);
        server.send_rpm_ack(&mac, req.invoke_id).await;
        server.stop().await;
    });

    let mut disabled = sample_point();
    disabled.enabled = false;
    let mut invalid = sample_point();
    invalid.object_type = "unknown_type".into();
    let points = [sample_point(), disabled, invalid];

    let outcome = poll_points_once_with_client(&client, &MqttConfig::default(), &points, 4, None)
        .await
        .unwrap();
    assert_eq!(outcome.failures.len(), 1);
    assert!(outcome.warnings.is_empty());
    assert_eq!(outcome.samples.len(), 1);
    assert_eq!(outcome.samples[0].value, TelemetryValue::Number(72.0));

    let cancelled = AtomicBool::new(true);
    let skipped = poll_points_once_with_client(
        &client,
        &MqttConfig::default(),
        &[sample_point()],
        4,
        Some(&cancelled),
    )
    .await
    .unwrap();
    assert!(skipped.samples.is_empty() && skipped.failures.is_empty());

    task.await.unwrap();
    client.stop().await.unwrap();
}

#[tokio::test]
async fn falls_back_to_single_read_after_rpm_timeout() {
    let (mut client, mut server) = MockServer::start_pair(40).await;
    let task = tokio::spawn(async move {
        let (_, first) = server.recv_confirmed().await;
        assert_eq!(
            first.service_choice,
            ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE
        );
        loop {
            let (mac, req) = server.recv_confirmed().await;
            if req.service_choice == ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE {
                continue;
            }
            assert_eq!(req.service_choice, ConfirmedServiceChoice::READ_PROPERTY);
            let rp = ReadPropertyRequest::decode(&req.service_request).unwrap();
            server
                .send_rp_ack(&mac, req.invoke_id, rp, real(72.0))
                .await;
            break;
        }
        server.stop().await;
    });

    let outcome =
        poll_points_once_with_client(&client, &MqttConfig::default(), &[sample_point()], 4, None)
            .await
            .unwrap();
    assert!(outcome.failures.is_empty());
    assert_eq!(outcome.warnings.len(), 1);
    assert_eq!(outcome.samples.len(), 1);
    assert_eq!(outcome.samples[0].value, TelemetryValue::Number(72.0));

    task.await.unwrap();
    client.stop().await.unwrap();
}

fn read_property_value(request: &ReadPropertyRequest) -> Vec<u8> {
    match (
        request.object_identifier.object_type(),
        request.property_identifier,
        request.property_array_index,
    ) {
        (ObjectType::DEVICE, PropertyIdentifier::OBJECT_LIST, Some(0)) => vec![0x21, 1],
        (ObjectType::DEVICE, PropertyIdentifier::OBJECT_LIST, Some(1)) => {
            object_id(ObjectType::ANALOG_INPUT, 1)
        }
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::OBJECT_NAME, None) => {
            character_string("Supply Temp")
        }
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::DESCRIPTION, None) => {
            character_string("AHU supply temperature")
        }
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::UNITS, None) => vec![0x91, 62],
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::PRESENT_VALUE, None) => real(72.0),
        other => panic!("unexpected read-property request: {other:?}"),
    }
}

fn sample_point() -> PointConfig {
    PointConfig {
        device_instance: DEVICE_INSTANCE,
        device_label: "device_5678".into(),
        object_instance: 1,
        ..PointConfig::default()
    }
}

fn real(value: f32) -> Vec<u8> {
    let mut bytes = vec![0x44];
    bytes.extend_from_slice(&value.to_bits().to_be_bytes());
    bytes
}

fn character_string(value: &str) -> Vec<u8> {
    let mut bytes = vec![0x75, (value.len() + 1) as u8, 0x00];
    bytes.extend_from_slice(value.as_bytes());
    bytes
}

fn object_id(object_type: ObjectType, instance: u32) -> Vec<u8> {
    let raw = ((object_type.to_raw() & 0x3ff) << 22) | (instance & 0x3f_ffff);
    let mut bytes = vec![0xC4];
    bytes.extend_from_slice(&raw.to_be_bytes());
    bytes
}
