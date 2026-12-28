use garde::Validate;
use serde::{Deserialize, Serialize};

use crate::ingest::export::RecordSkip;

#[derive(Deserialize, Serialize)]
struct Record {
    #[serde(alias = "nodeName")]
    node_name: Option<String>,
    time: Option<String>,
    #[serde(alias = "processExec")]
    process_exec: Option<ProcessExec>,
    #[serde(alias = "processExit")]
    process_exit: Option<ProcessExit>,
}

#[derive(Deserialize, Serialize)]
struct ProcessExec {
    process: Process,
}

#[derive(Deserialize, Serialize)]
struct ProcessExit {
    process: Process,
    status: Option<u32>,
    signal: Option<String>,
}

#[derive(Deserialize, Serialize, Validate)]
#[garde(allow_unvalidated)]
struct Process {
    #[garde(required, dive)]
    pod: Option<Pod>,
    pid: Option<u32>,
    uid: Option<u32>,
    #[serde(alias = "execId")]
    exec_id: Option<String>,
    #[serde(alias = "parentExecId")]
    parent_exec_id: Option<String>,
    binary: Option<String>,
    docker: Option<String>,
    #[serde(alias = "startTime")]
    start_time: Option<String>,
}

#[derive(Deserialize, Serialize, Validate)]
#[garde(allow_unvalidated)]
struct Pod {
    #[garde(length(min = 1))]
    namespace: String,
    #[garde(length(min = 1))]
    name: String,
    uid: Option<String>,
    container: Option<Container>,
}

#[derive(Deserialize, Serialize)]
struct Container {
    name: Option<String>,
    id: Option<String>,
    image: Option<Image>,
}

#[derive(Deserialize, Serialize)]
struct Image {
    name: Option<String>,
}

pub(super) fn select(line: &[u8]) -> Result<Vec<u8>, RecordSkip> {
    let mut record: Record = serde_json::from_slice(line).map_err(|_| RecordSkip::InvalidRecord)?;
    let process = if let Some(exec) = &record.process_exec {
        record.process_exit = None;
        &exec.process
    } else {
        &record
            .process_exit
            .as_ref()
            .ok_or(RecordSkip::Filtered)?
            .process
    };
    process.validate().map_err(|_| {
        if process.pod.is_none() {
            RecordSkip::Filtered
        } else {
            RecordSkip::MissingField
        }
    })?;
    serde_json::to_vec(&record).map_err(|_| RecordSkip::Projection)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn process(rng: &mut fastrand::Rng) -> Process {
        Process {
            pod: Some(Pod {
                namespace: format!("namespace-{:x}", rng.u32(..)),
                name: format!("pod-{:x}", rng.u32(..)),
                uid: Some(format!("{:x}", rng.u128(..))),
                container: Some(Container {
                    name: Some(format!("container-{:x}", rng.u32(..))),
                    id: Some(format!("containerd://{:x}", rng.u128(..))),
                    image: Some(Image {
                        name: Some(format!("image-{:x}:test", rng.u32(..))),
                    }),
                }),
            }),
            pid: Some(rng.u32(1..=65_535)),
            uid: Some(rng.u32(0..=65_535)),
            exec_id: Some(format!("{:x}", rng.u128(..))),
            parent_exec_id: Some(format!("{:x}", rng.u128(..))),
            binary: Some(format!("/usr/bin/program-{:x}", rng.u32(..))),
            docker: None,
            start_time: Some("2026-12-09T06:59:59Z".into()),
        }
    }

    fn event(rng: &mut fastrand::Rng) -> Record {
        Record {
            node_name: Some(format!("worker-{:x}", rng.u32(..))),
            time: Some("2026-12-09T07:00:00Z".into()),
            process_exec: Some(ProcessExec {
                process: process(rng),
            }),
            process_exit: None,
        }
    }

    #[test]
    fn test_keeps_only_fields_used_by_the_process_normalizer()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut rng = fastrand::Rng::with_seed(1);
        let exec = event(&mut rng);
        let exit = Record {
            process_exec: None,
            process_exit: Some(ProcessExit {
                process: process(&mut rng),
                status: Some(7),
                signal: None,
            }),
            ..event(&mut rng)
        };

        for (record, field, camel_case) in [
            (exec, "process_exec", None),
            (exit, "process_exit", Some("processExit")),
        ] {
            let expected = serde_json::to_value(record)?;
            let mut input = expected.clone();
            input[field]["process"]["arguments"] = json!("sensitive");
            input[field]["parent"] = json!({"arguments": "sensitive"});
            input[field]["process"]["pod"]["pod_labels"] = json!({"app": "sensitive"});
            input[field]["process"]["pod"]["container"]["image"]["id"] = json!("ignored");

            if let Some(alias) = camel_case {
                let fields = input.as_object_mut().ok_or("expected an object")?;
                let node = fields.remove("node_name").ok_or("missing node name")?;
                fields.insert("nodeName".into(), node);
                let mut detail = fields.remove(field).ok_or("missing event details")?;
                let process = detail["process"].as_object_mut().ok_or("missing process")?;
                let exec_id = process.remove("exec_id").ok_or("missing exec ID")?;
                process.insert("execId".into(), exec_id);
                fields.insert(alias.into(), detail);
            } else {
                input[field]["status"] = json!(7);
            }

            let selected = select(&serde_json::to_vec(&input)?)?;
            assert_eq!(serde_json::from_slice::<Value>(&selected)?, expected);
        }
        Ok(())
    }

    #[test]
    fn test_filters_unrelated_events_and_processes_without_pod_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut rng = fastrand::Rng::with_seed(2);
        let mut host = event(&mut rng);
        let exec = host.process_exec.as_mut().ok_or("expected exec event")?;
        exec.process.pod = None;
        let mut unrelated = serde_json::to_value(event(&mut rng))?;
        let fields = unrelated.as_object_mut().ok_or("expected an object")?;
        let process = fields.remove("process_exec").ok_or("missing process")?;
        fields.insert("process_kprobe".into(), process);

        assert_eq!(
            select(&serde_json::to_vec(&unrelated)?),
            Err(RecordSkip::Filtered)
        );
        assert_eq!(
            select(&serde_json::to_vec(&host)?),
            Err(RecordSkip::Filtered)
        );
        assert_eq!(select(b"{"), Err(RecordSkip::InvalidRecord));
        for field in ["namespace", "name"] {
            let mut incomplete = serde_json::to_value(event(&mut rng))?;
            incomplete["process_exec"]["process"]["pod"][field] = json!("");
            assert_eq!(
                select(&serde_json::to_vec(&incomplete)?),
                Err(RecordSkip::MissingField)
            );
        }
        Ok(())
    }
}
