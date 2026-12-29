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
use futures_util::future::BoxFuture;
use maka_event_log::{
    ROOT_MIGRATIONS,
    root::{RootNamespaces, RootOwner, private_directory},
    root_store::RootStore,
};
use maka_host_runtime::application::{
    Application, Context, Handler, HandlerResult, NativeActivation, NativeContext, NativeOwner,
    NativeRegistry, transport::PeerPolicy,
};
use maka_packages::Package;
use maka_plugin_core::{
    contract::{Contract, Interface, ServiceTarget, Transport},
    runtime::Published,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

struct Unused;
impl Handler for Unused {
    fn call(
        &self,
        method: String,
        _input: Value,
        _context: Context,
    ) -> BoxFuture<'static, HandlerResult> {
        Box::pin(async move { Err(format!("unexpected method {method}").into()) })
    }
}

struct Reconfigurable;
impl NativeOwner for Reconfigurable {
    fn close(&self) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
    fn reconfigure(&self, _configuration: &Value) -> bool {
        true
    }
}

fn contract() -> Contract {
    Contract {
        name: "test.Reconfiguration".into(),
        version: 1,
        transport: Transport::Local,
        interface: Interface::Service {
            methods: BTreeMap::new(),
        },
    }
}

fn package(name: &str) -> Package {
    let id = format!("test.{name}");
    Package::new(BTreeMap::from([(
        "maka.extension.json".into(),
        serde_json::to_vec(
            &json!({"schemaVersion": 1, "id": id, "application": {"host": {
                "implementation": {"kind": "native", "implementation": id},
                "configuration": {"type": "object"},
                "imports": {},
                "exports": {"own": {"contract": contract(), "availability": "required"}}
            }}}),
        )
        .unwrap(),
    )]))
    .unwrap()
}

type Activations = Arc<Mutex<Vec<String>>>;

fn register(
    native: &mut NativeRegistry,
    name: &str,
    owner: Arc<dyn NativeOwner>,
    activations: &Activations,
) {
    let activations = activations.clone();
    native
        .insert(
            format!("test.{name}"),
            Arc::new(move |context: NativeContext, _| {
                let own = ServiceTarget::Export { name: "own".into() };
                let basis = context
                    .services()
                    .binding(&own)
                    .unwrap()
                    .execution_basis()
                    .into();
                activations.lock().unwrap().push(basis);
                let owner = owner.clone();
                Box::pin(async move {
                    NativeActivation {
                        exports: Ok(BTreeMap::from([(
                            "own".into(),
                            Published {
                                contract: contract(),
                                value: Arc::new(Unused) as Arc<dyn Handler>,
                            },
                        )])),
                        owner,
                    }
                })
            }),
        )
        .unwrap();
}

#[tokio::test]
async fn accepted_reconfiguration_keeps_the_activation_and_its_recovery_identity() {
    let dir = tempfile::tempdir().unwrap();
    private_directory(dir.path()).unwrap();
    let namespaces = RootNamespaces {
        ownership: dir.path().join("ownership"),
        control: dir.path().join("control"),
    };
    let root = Arc::new(RootOwner::create(&dir.path().join("root"), &namespaces).unwrap());
    let store = Arc::new(RootStore::open(root, ROOT_MIGRATIONS).await.unwrap());
    let deployment = Uuid::new_v4();
    let keys = [Uuid::new_v4(), Uuid::new_v4()];
    let commit = async |expected: u64, setting: &str| {
        let packages = [package("accepting"), package("refusing")];
        let instance = |index: usize| {
            json!({
                "key": keys[index],
                "package": {"source": "pinned", "package": packages[index].application_ref()},
                "usePackage": "host",
                "configuration": {"values": {"setting": setting}}
            })
        };
        let input = json!({"instances": {"accepting": instance(0), "refusing": instance(1)}});
        store
            .commit_application(
                deployment,
                expected,
                serde_json::from_value(input).unwrap(),
                vec![],
                packages.to_vec(),
            )
            .await
            .unwrap()
    };
    let accepting = Activations::default();
    let refusing = Activations::default();
    let start = async || {
        let mut native = NativeRegistry::default();
        register(
            &mut native,
            "accepting",
            Arc::new(Reconfigurable),
            &accepting,
        );
        register(&mut native, "refusing", Arc::new(()), &refusing);
        let loaded = store.load_application(deployment).await.unwrap().unwrap();
        let policy = Arc::new(PeerPolicy::default());
        let application =
            Application::start_loaded(store.clone(), loaded, native, policy.issuer(), policy, None)
                .unwrap();
        application.ready().await.unwrap();
        application
    };

    commit(0, "first").await;
    let application = start().await;
    let next = commit(1, "second").await;
    application.adopt_committed(next).await.unwrap();
    application.ready().await.unwrap();
    assert_eq!(accepting.lock().unwrap().len(), 1);
    assert_eq!(refusing.lock().unwrap().len(), 2);
    application.shutdown().await.unwrap();

    start().await.shutdown().await.unwrap();
    let bases = accepting.lock().unwrap();
    assert_eq!(bases.len(), 2);
    assert_eq!(bases[0], bases[1]);
}
