use crate::profiles::Profile;
use anyhow::Result;
use iroh::{EndpointAddr, SecretKey, TransportAddr};
use mesh_llm_protocol::proto::node::{
    self as proto, NodeRecord, PeerAnnouncement, SignedNodeRecord,
};
use prost::Message;

pub(crate) fn announcement(
    key: &SecretKey,
    addr: &EndpointAddr,
    profile: &Profile,
    mesh_id: &str,
    port: u16,
) -> Result<PeerAnnouncement> {
    let descriptors: Vec<_> = profile
        .models
        .iter()
        .enumerate()
        .map(|(i, model)| proto::ServedModelDescriptor {
            identity: Some(proto::ServedModelIdentity {
                model_name: model.id.into(),
                is_primary: i == 0,
                source_kind: proto::ModelSourceKind::HuggingFace as i32,
                canonical_ref: Some(model.id.into()),
                repository: Some(model.id.into()),
                ..Default::default()
            }),
            metadata: Some(proto::ServedModelMetadata {
                architecture: Some(model.architecture.into()),
                parameter_count_b: Some(model.parameters_b),
                parameter_size: Some(format!("{:.1}B", model.parameters_b)),
                quant: Some("Q4_K_M".into()),
                native_context_length: Some(model.context),
                workload_class: Some(proto::ModelWorkloadClass::CausalGeneration as i32),
                ..Default::default()
            }),
            ..Default::default()
        })
        .collect();
    let models: Vec<String> = profile.models.iter().map(|m| m.id.into()).collect();
    Ok(PeerAnnouncement {
        endpoint_id: key.public().as_bytes().to_vec(),
        role: proto::NodeRole::Host as i32,
        http_port: Some(u32::from(port)),
        version: Some("0.78.0".into()),
        hostname: Some(profile.hostname.clone()),
        gpu_name: Some(profile.gpu.into()),
        gpu_vram: Some(profile.accelerator_bytes.to_string()),
        is_soc: Some(profile.unified),
        hardware: Some(profile.hardware()),
        vram_bytes: profile.usable_bytes,
        mesh_id: Some(mesh_id.into()),
        serialized_addr: serde_json::to_vec(addr)?,
        serving_models: models.clone(),
        hosted_models: models.clone(),
        hosted_models_known: Some(true),
        primary_serving: models.first().cloned(),
        model_source: Some("huggingface".into()),
        served_model_identities: descriptors
            .iter()
            .filter_map(|d| d.identity.clone())
            .collect(),
        served_model_runtime: profile
            .models
            .iter()
            .map(|m| proto::ModelRuntimeDescriptor {
                model_name: m.id.into(),
                context_length: Some(m.context),
                ready: true,
                ..Default::default()
            })
            .collect(),
        served_model_descriptors: descriptors,
        inference_admission_state: Some(proto::InferenceAdmissionState::Accepting as i32),
        ..Default::default()
    })
}

pub(crate) fn signed_record(
    key: &SecretKey,
    ann: &PeerAnnouncement,
    now_ms: u64,
) -> Result<SignedNodeRecord> {
    let addr: EndpointAddr = serde_json::from_slice(&ann.serialized_addr)?;
    let record = NodeRecord {
        role: ann.role,
        http_port: ann.http_port,
        version: ann.version.clone().unwrap_or_default(),
        addrs: addr
            .addrs
            .iter()
            .map(|a| proto::TransportAddr {
                addr: Some(match a {
                    TransportAddr::Relay(url) => {
                        proto::transport_addr::Addr::RelayUrl(url.to_string())
                    }
                    TransportAddr::Ip(ip) => proto::transport_addr::Addr::Ip(ip.to_string()),
                    _ => unreachable!("only relay and IP addresses are advertised"),
                }),
            })
            .collect(),
        hardware: ann.hardware.clone(),
        vram_bytes: ann.vram_bytes,
        mesh_id: ann.mesh_id.clone().unwrap_or_default(),
        serving_models: ann.serving_models.clone(),
        hosted_models: ann.hosted_models.clone(),
        served_models: ann.served_model_descriptors.clone(),
        served_runtime: ann.served_model_runtime.clone(),
        model_source: ann.model_source.clone().unwrap_or_default(),
        admission_state: ann.inference_admission_state.unwrap_or_default(),
        ..Default::default()
    };
    let mut signed = Vec::new();
    signed.extend_from_slice(key.public().as_bytes());
    signed.extend_from_slice(&now_ms.to_be_bytes());
    signed.extend_from_slice(&now_ms.to_be_bytes());
    signed.extend_from_slice(&record.encode_to_vec());
    let mut input = b"mesh-llm-node-record-v1\0".to_vec();
    input.extend_from_slice(&signed);
    Ok(SignedNodeRecord {
        signature: key.sign(&input).to_bytes().to_vec(),
        signed,
        hop: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_llm_protocol::protocol::{validate_node_record, validate_peer_announcement};
    #[test]
    fn signed_advertisements_match_endpoint_identity_and_protocol_contract() {
        let key = SecretKey::generate();
        let ann = announcement(
            &key,
            &EndpointAddr::new(key.public()),
            &crate::profiles::profile(0),
            "test",
            19438,
        )
        .unwrap();
        validate_peer_announcement(&ann).unwrap();
        let signed = signed_record(&key, &ann, 1000).unwrap();
        let mut input = b"mesh-llm-node-record-v1\0".to_vec();
        input.extend_from_slice(&signed.signed);
        key.public()
            .verify(
                &input,
                &iroh::Signature::from_bytes(&signed.signature.clone().try_into().unwrap()),
            )
            .unwrap();
        let record = NodeRecord::decode(&signed.signed[48..]).unwrap();
        validate_node_record(&record).unwrap();
        assert_eq!(record.serving_models, ann.serving_models);
        assert!(
            record.served_models.iter().all(|model| model
                .metadata
                .as_ref()
                .unwrap()
                .workload_class
                == Some(proto::ModelWorkloadClass::CausalGeneration as i32))
        );
        assert_eq!(record.hardware, ann.hardware);
    }
}
