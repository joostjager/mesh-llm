use mesh_llm_protocol::proto::node::{GpuInfo, HardwareInfo, MemoryInfo};
use serde::Serialize;

const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Copy, Serialize)]
pub(crate) struct Model {
    pub id: &'static str,
    pub architecture: &'static str,
    pub parameters_b: f64,
    pub context: u32,
}

const QWEN8: Model = Model {
    id: "Qwen/Qwen3-8B",
    architecture: "qwen3",
    parameters_b: 8.2,
    context: 32768,
};
const QWEN14: Model = Model {
    id: "Qwen/Qwen3-14B",
    architecture: "qwen3",
    parameters_b: 14.8,
    context: 32768,
};
const QWEN32: Model = Model {
    id: "Qwen/Qwen3-32B",
    architecture: "qwen3",
    parameters_b: 32.8,
    context: 32768,
};
const LLAMA8: Model = Model {
    id: "meta-llama/Llama-3.1-8B-Instruct",
    architecture: "llama",
    parameters_b: 8.0,
    context: 32768,
};
const LLAMA70: Model = Model {
    id: "meta-llama/Llama-3.1-70B-Instruct",
    architecture: "llama",
    parameters_b: 70.6,
    context: 32768,
};
const GEMMA4: Model = Model {
    id: "google/gemma-3-4b-it",
    architecture: "gemma3",
    parameters_b: 4.3,
    context: 32768,
};
const GEMMA12: Model = Model {
    id: "google/gemma-3-12b-it",
    architecture: "gemma3",
    parameters_b: 12.2,
    context: 32768,
};
const NEMO: Model = Model {
    id: "mistralai/Mistral-Nemo-Instruct-2407",
    architecture: "llama",
    parameters_b: 12.2,
    context: 32768,
};
const PHI: Model = Model {
    id: "microsoft/Phi-4-mini-instruct",
    architecture: "phi3",
    parameters_b: 3.8,
    context: 32768,
};

#[derive(Clone, Serialize)]
pub(crate) struct Profile {
    pub hostname: String,
    pub gpu: &'static str,
    pub accelerator_bytes: u64,
    pub usable_bytes: u64,
    pub system_ram_bytes: u64,
    pub unified: bool,
    pub models: Vec<Model>,
}

pub(crate) fn profile(index: usize) -> Profile {
    let (name, gpu, vram, ram, unified, models) = match index % 10 {
        0 => (
            "atlas-workstation",
            "NVIDIA GeForce RTX 4090",
            24,
            64,
            false,
            vec![QWEN8, LLAMA8, PHI],
        ),
        1 => (
            "orion-desktop",
            "NVIDIA GeForce RTX 5090",
            32,
            128,
            false,
            vec![QWEN14, GEMMA4],
        ),
        2 => (
            "nova-studio",
            "Apple M4 Max",
            64,
            64,
            true,
            vec![QWEN32, GEMMA12],
        ),
        3 => (
            "cedar-gpu",
            "NVIDIA RTX 6000 Ada Generation",
            48,
            128,
            false,
            vec![QWEN32, NEMO],
        ),
        4 => (
            "luna-macbook",
            "Apple M4 Pro",
            48,
            48,
            true,
            vec![QWEN14, NEMO],
        ),
        5 => (
            "vega-inference",
            "NVIDIA A100 80GB PCIe",
            80,
            256,
            false,
            vec![LLAMA70, QWEN14],
        ),
        6 => (
            "aurora-studio",
            "Apple M3 Ultra",
            192,
            192,
            true,
            vec![LLAMA70, QWEN32, GEMMA12],
        ),
        7 => (
            "quartz-server",
            "NVIDIA L40S",
            48,
            256,
            false,
            vec![QWEN32, LLAMA8],
        ),
        8 => (
            "sierra-desktop",
            "NVIDIA GeForce RTX 3090",
            24,
            64,
            false,
            vec![LLAMA8, GEMMA4, PHI],
        ),
        _ => (
            "polaris-compute",
            "NVIDIA H100 PCIe",
            80,
            512,
            false,
            vec![LLAMA70, GEMMA12],
        ),
    };
    let total = vram * GIB;
    Profile {
        hostname: format!("{name}-{:02}", index / 10 + 1),
        gpu,
        accelerator_bytes: total,
        usable_bytes: if unified {
            total * 3 / 4
        } else {
            total - 2 * GIB
        },
        system_ram_bytes: ram * GIB,
        unified,
        models,
    }
}

impl Profile {
    pub(crate) fn hardware(&self) -> HardwareInfo {
        HardwareInfo {
            hostname: Some(self.hostname.clone()),
            is_soc: Some(self.unified),
            gpus: vec![GpuInfo {
                name: Some(self.gpu.into()),
                vram_bytes: Some(self.accelerator_bytes.to_string()),
                reserved_bytes: Some((self.accelerator_bytes - self.usable_bytes).to_string()),
                ..Default::default()
            }],
            memory: Some(MemoryInfo {
                total_bytes: Some(self.accelerator_bytes),
                reserved_bytes: Some(0),
                configured_reserve_bytes: Some(self.accelerator_bytes - self.usable_bytes),
                usable_bytes: Some(self.usable_bytes),
                system_ram_bytes: Some(self.system_ram_bytes),
                ram_offload_bytes: Some(0),
                platform_reserve_bytes: Some(0),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn profiles_have_unique_names_consistent_memory_and_plausible_model_fit() {
        let profiles: Vec<_> = (0..50).map(profile).collect();
        let names: std::collections::HashSet<_> = profiles.iter().map(|p| &p.hostname).collect();
        assert_eq!(names.len(), 50);
        for p in profiles {
            let memory = p.hardware().memory.unwrap();
            assert_eq!(
                memory.total_bytes.unwrap(),
                memory.usable_bytes.unwrap() + memory.configured_reserve_bytes.unwrap()
            );
            let estimated_weights = p
                .models
                .iter()
                .map(|m| m.parameters_b * 0.65 * 1e9)
                .sum::<f64>();
            assert!(estimated_weights < p.usable_bytes as f64, "{}", p.hostname);
        }
    }
}
