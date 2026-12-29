/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use super::*;

pub(crate) struct Runtimes {
    configuration: Option<ExternalConfiguration>,
    commands: BTreeMap<ExternalRuntime, NativeCommand>,
    names: BTreeMap<ExternalRuntime, String>,
    basis: String,
    revision: u64,
}

impl Runtimes {
    fn new(
        identity: &Identity,
        configuration: Option<ExternalConfiguration>,
        revision: u64,
    ) -> Result<Self, String> {
        let mut commands = BTreeMap::new();
        let mut names = BTreeMap::new();
        if let Some(configuration) = &configuration {
            for runtime in configuration.enabled_runtimes() {
                let command =
                    configuration
                        .command(runtime)
                        .cloned()
                        .unwrap_or_else(|| NativeCommand {
                            executable: runtime.executable().into(),
                            args: Vec::new(),
                            env: BTreeMap::new(),
                        });
                runtime::validate_command(runtime, &command)?;
                let key = ExternalRuntime::Native(runtime);
                commands.insert(key.clone(), command);
                names.insert(key, runtime.name().into());
            }
            for (id, agent) in &configuration.acp_agents {
                agent.validate(id)?;
                if agent.enabled {
                    let key = ExternalRuntime::Acp(id.clone());
                    commands.insert(key.clone(), agent.as_command());
                    names.insert(key, agent.name.clone());
                }
            }
        }
        let basis = identity.basis(&commands)?;
        Ok(Self {
            configuration,
            commands,
            names,
            basis,
            revision,
        })
    }

    pub(crate) fn configuration(&self) -> Option<&ExternalConfiguration> {
        self.configuration.as_ref()
    }

    pub(crate) fn basis(&self) -> &str {
        &self.basis
    }

    pub(super) fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }

    pub(super) fn enabled(&self) -> impl Iterator<Item = &ExternalRuntime> {
        self.commands.keys()
    }

    pub(super) fn commands(&self) -> &BTreeMap<ExternalRuntime, NativeCommand> {
        &self.commands
    }

    pub(crate) fn contains(&self, runtime: &ExternalRuntime) -> bool {
        self.commands.contains_key(runtime)
    }

    pub(super) fn display_name(&self, runtime: &ExternalRuntime) -> String {
        self.names
            .get(runtime)
            .cloned()
            .unwrap_or_else(|| runtime.as_str().to_owned())
    }

    pub(crate) fn require(&self, runtime: Option<&str>) -> Result<ExternalRuntime, Error> {
        self.require_command(runtime).map(|(runtime, _)| runtime)
    }

    pub(super) fn require_command(
        &self,
        runtime: Option<&str>,
    ) -> Result<(ExternalRuntime, &NativeCommand), Error> {
        let runtime =
            ExternalRuntime::parse(runtime.ok_or_else(|| {
                Error::Invalid("External agent requires a runtime selection".into())
            })?)
            .map_err(Error::Invalid)?;
        let Some(command) = self.commands.get(&runtime) else {
            return Err(Error::Invalid(format!(
                "External agent runtime is not enabled: {}",
                runtime.as_str()
            )));
        };
        Ok((runtime, command))
    }

    pub(super) async fn fingerprint(
        &self,
        runtime: &ExternalRuntime,
        cwd: &str,
    ) -> Option<probe_cache::ProbeFingerprint> {
        let command = self.commands.get(runtime)?;
        probe_cache::compute_fingerprint(runtime, &self.display_name(runtime), command, cwd).await
    }
}

pub(super) struct ConfiguredRuntimes {
    identity: Identity,
    current: tokio::sync::watch::Sender<Arc<Runtimes>>,
    superseded: std::sync::Mutex<BTreeMap<String, Arc<Runtimes>>>,
}

impl ConfiguredRuntimes {
    pub(super) fn new(
        identity: Identity,
        configuration: Option<ExternalConfiguration>,
    ) -> Result<Self, String> {
        let current = Arc::new(Runtimes::new(&identity, configuration, 0)?);
        Ok(Self {
            identity,
            current: tokio::sync::watch::channel(current).0,
            superseded: Default::default(),
        })
    }

    pub(super) fn current(&self) -> Arc<Runtimes> {
        self.current.borrow().clone()
    }

    pub(super) fn changes(&self) -> tokio::sync::watch::Receiver<Arc<Runtimes>> {
        self.current.subscribe()
    }

    pub(super) fn accepted(&self, basis: &str) -> Option<Arc<Runtimes>> {
        let current = self.current();
        if current.basis == basis {
            return Some(current);
        }
        self.superseded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(basis)
            .cloned()
    }

    pub(super) fn replace(
        &self,
        configuration: Option<ExternalConfiguration>,
    ) -> Result<(), String> {
        let previous = self.current();
        let next = Runtimes::new(&self.identity, configuration, previous.revision + 1)?;
        self.superseded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(previous.basis.clone(), previous);
        self.current.send_replace(Arc::new(next));
        Ok(())
    }
}

pub(super) struct Identity {
    pub root: String,
    pub state_domain: String,
    pub deployment: Uuid,
    pub instance: maka_plugin_core::composition::InstanceId,
    pub package: maka_plugin_core::package::PackageRef,
}

impl Identity {
    // Run descriptors persist these bytes: changing them retires every parked external run.
    fn basis(&self, commands: &BTreeMap<ExternalRuntime, NativeCommand>) -> Result<String, String> {
        let encoded = serde_json::to_vec(&(
            "maka.native-external-basis.v2",
            &self.root,
            &self.state_domain,
            self.deployment,
            &self.instance,
            &self.package,
            commands,
        ))
        .map_err(|error| error.to_string())?;
        Ok(hex::encode(Sha256::digest(encoded)))
    }
}
