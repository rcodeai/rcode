//! Deterministic in-memory Cargo metadata fixtures for fast unit tests
//! (`BLD-ACC-01`, `BLD-ACC-02`, `CTR-INV-07`).

use cargo_metadata::{Metadata, Package};
use serde_json::{json, Value};

pub(crate) const ROOT_DIR: &str = "/fixtures/preset";
pub(crate) const ROOT_MANIFEST: &str = "/fixtures/preset/Cargo.toml";

pub(crate) fn lockfile_path() -> String {
    cargo_metadata::camino::Utf8Path::new(ROOT_DIR)
        .join("Cargo.lock")
        .to_string()
}

pub(crate) fn root_package(metadata: &Metadata) -> &Package {
    metadata.root_package().expect("fixture has a root package")
}

fn package_id(name: &str) -> String {
    format!("pkg:{name}")
}

fn dependency(name: &str, rename: Option<&str>, optional: bool, kind: &str) -> Value {
    json!({
        "name": name,
        "source": null,
        "req": "*",
        "kind": kind,
        "optional": optional,
        "uses_default_features": true,
        "features": [],
        "target": null,
        "rename": rename,
        "registry": null,
        "path": null
    })
}

fn lib_target(crate_name: &str) -> Value {
    json!({
        "kind": ["lib"],
        "crate_types": ["lib"],
        "name": crate_name,
        "src_path": format!("/fixtures/src/{crate_name}/lib.rs"),
        "edition": "2021",
        "doctest": true,
        "test": true,
        "doc": true
    })
}

fn bin_target(crate_name: &str) -> Value {
    json!({
        "kind": ["bin"],
        "crate_types": ["bin"],
        "name": crate_name,
        "src_path": format!("/fixtures/src/{crate_name}/main.rs"),
        "edition": "2021",
        "doctest": false,
        "test": true,
        "doc": false
    })
}

fn package(
    name: &str,
    manifest_path: &str,
    metadata: Value,
    features: Value,
    dependencies: Vec<Value>,
    targets: Vec<Value>,
) -> Value {
    json!({
        "name": name,
        "version": "0.1.0",
        "id": package_id(name),
        "source": null,
        "description": null,
        "dependencies": dependencies,
        "license": null,
        "license_file": null,
        "targets": targets,
        "features": features,
        "manifest_path": manifest_path,
        "categories": [],
        "keywords": [],
        "readme": null,
        "repository": null,
        "homepage": null,
        "documentation": null,
        "edition": "2021",
        "metadata": metadata,
        "links": null,
        "publish": null,
        "default_run": null,
        "rust_version": null
    })
}

fn extension_package(name: &str, manifest_path: &str, entry: Option<&str>) -> Value {
    let metadata = match entry {
        Some(entry) => json!({ "rcode": { "entry": entry } }),
        None => json!({ "rcode": {} }),
    };
    package(
        name,
        manifest_path,
        metadata,
        json!({}),
        Vec::new(),
        vec![lib_target(&name.replace('-', "_"))],
    )
}

fn plain_package(name: &str, manifest_path: &str) -> Value {
    package(
        name,
        manifest_path,
        Value::Null,
        json!({}),
        Vec::new(),
        vec![lib_target(&name.replace('-', "_"))],
    )
}

fn node(id: &str, deps: Vec<Value>) -> Value {
    let dependency_ids: Vec<Value> = deps.iter().map(|dependency| dependency["pkg"].clone()).collect();
    json!({
        "id": id,
        "deps": deps,
        "dependencies": dependency_ids,
        "features": []
    })
}

fn node_dep(extern_name: &str, package: &str, kind: &str) -> Value {
    json!({
        "name": extern_name,
        "pkg": package_id(package),
        "dep_kinds": [{ "kind": kind, "target": null }]
    })
}

fn metadata(root: Value, packages: Vec<Value>, nodes: Vec<Value>) -> Metadata {
    let root_id = root["id"].clone();
    let mut all_packages = vec![root];
    all_packages.extend(packages);
    let value = json!({
        "packages": all_packages,
        "workspace_members": [root_id.clone()],
        "workspace_default_members": [root_id.clone()],
        "resolve": { "nodes": nodes, "root": root_id },
        "workspace_root": ROOT_DIR,
        "target_directory": format!("{ROOT_DIR}/target"),
        "version": 1,
        "metadata": null
    });
    serde_json::from_value(value).expect("fixture must deserialize as cargo metadata")
}

pub(crate) fn minimal_metadata() -> Metadata {
    let root = package(
        "minimal-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({}),
        Vec::new(),
        vec![bin_target("minimal_preset")],
    );
    metadata(
        root,
        Vec::new(),
        vec![node("pkg:minimal-preset", Vec::new())],
    )
}

pub(crate) fn multiple_metadata(reverse: bool) -> Metadata {
    let root_dependencies = vec![
        dependency("rcode-agent-runtime", None, false, "normal"),
        dependency("rcode-observability", None, false, "normal"),
        dependency("rcode-core", None, false, "normal"),
        dependency("my-user-hook", None, false, "normal"),
        dependency("dev-only-ext", None, false, "dev"),
    ];
    let root = package(
        "chatbot-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({}),
        root_dependencies,
        vec![bin_target("chatbot_preset")],
    );

    let mut packages = vec![
        plain_package("rcode-core", "/fixtures/rcode-core/Cargo.toml"),
        extension_package(
            "rcode-agent-runtime",
            "/fixtures/rcode-agent-runtime/Cargo.toml",
            None,
        ),
        extension_package(
            "rcode-observability",
            "/fixtures/rcode-observability/Cargo.toml",
            Some("create_extension"),
        ),
        extension_package(
            "my-user-hook",
            "/fixtures/my-user-hook/Cargo.toml",
            Some("extensions::make"),
        ),
        extension_package(
            "dev-only-ext",
            "/fixtures/dev-only-ext/Cargo.toml",
            None,
        ),
        extension_package(
            "transitive-ext",
            "/fixtures/transitive-ext/Cargo.toml",
            None,
        ),
    ];
    let mut root_deps = vec![
        node_dep("rcode_agent_runtime", "rcode-agent-runtime", "normal"),
        node_dep("rcode_observability", "rcode-observability", "normal"),
        node_dep("rcode_core", "rcode-core", "normal"),
        node_dep("my_user_hook", "my-user-hook", "normal"),
        node_dep("dev_only_ext", "dev-only-ext", "dev"),
    ];
    if reverse {
        packages.reverse();
        root_deps.reverse();
    }

    metadata(
        root,
        packages,
        vec![
            node("pkg:chatbot-preset", root_deps),
            node(
                "pkg:rcode-agent-runtime",
                vec![node_dep("transitive_ext", "transitive-ext", "normal")],
            ),
        ],
    )
}

pub(crate) fn renamed_metadata() -> Metadata {
    let root_dependencies = vec![
        dependency("some-ext", Some("my_alias"), false, "normal"),
        dependency("hyphen-ext", None, false, "normal"),
    ];
    let root = package(
        "rename-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({}),
        root_dependencies,
        vec![bin_target("rename_preset")],
    );

    let packages = vec![
        extension_package("some-ext", "/fixtures/some-ext/Cargo.toml", None),
        extension_package("hyphen-ext", "/fixtures/hyphen-ext/Cargo.toml", None),
    ];
    let root_deps = vec![
        node_dep("my_alias", "some-ext", "normal"),
        node_dep("hyphen_ext", "hyphen-ext", "normal"),
    ];

    metadata(root, packages, vec![node("pkg:rename-preset", root_deps)])
}

pub(crate) fn optional_metadata(include_optional: bool) -> Metadata {
    let root_dependencies = vec![
        dependency("base-ext", None, false, "normal"),
        dependency("mock-optional", None, true, "normal"),
    ];
    let root = package(
        "optional-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({ "with-optional": ["dep:mock_optional"] }),
        root_dependencies,
        vec![bin_target("optional_preset")],
    );

    let mut packages = vec![extension_package(
        "base-ext",
        "/fixtures/base-ext/Cargo.toml",
        None,
    )];
    let mut root_deps = vec![node_dep("base_ext", "base-ext", "normal")];
    if include_optional {
        packages.push(extension_package(
            "mock-optional",
            "/fixtures/mock-optional/Cargo.toml",
            None,
        ));
        root_deps.push(node_dep("mock_optional", "mock-optional", "normal"));
    }

    metadata(
        root,
        packages,
        vec![node("pkg:optional-preset", root_deps)],
    )
}

pub(crate) fn feature_metadata() -> Metadata {
    let root_dependencies = vec![
        dependency("base", None, false, "normal"),
        dependency("mock-optional", None, true, "normal"),
        dependency("fancy-ext", Some("fancy_alias"), true, "normal"),
    ];
    let root = package(
        "feature-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({
            "agent-runtime": [],
            "with-optional": ["dep:mock_optional"],
            "default": ["agent-runtime"]
        }),
        root_dependencies,
        vec![bin_target("feature_preset")],
    );
    metadata(
        root,
        Vec::new(),
        vec![node("pkg:feature-preset", Vec::new())],
    )
}

pub(crate) fn invalid_entry_metadata(package_name: &str, entry: &str) -> Metadata {
    let root = package(
        "invalid-entry-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({}),
        vec![dependency(
            package_name,
            Some("my_alias"),
            false,
            "normal",
        )],
        vec![bin_target("invalid_entry_preset")],
    );
    let manifest_path = format!("/fixtures/{package_name}/Cargo.toml");
    let extension = extension_package(package_name, &manifest_path, Some(entry));
    metadata(
        root,
        vec![extension],
        vec![node(
            "pkg:invalid-entry-preset",
            vec![node_dep("my_alias", package_name, "normal")],
        )],
    )
}

pub(crate) fn malformed_metadata(package_name: &str) -> Metadata {
    let root = package(
        "malformed-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({}),
        vec![dependency(
            package_name,
            Some("my_alias"),
            false,
            "normal",
        )],
        vec![bin_target("malformed_preset")],
    );
    let manifest_path = format!("/fixtures/{package_name}/Cargo.toml");
    let extension = package(
        package_name,
        &manifest_path,
        json!({ "rcode": 7 }),
        json!({}),
        Vec::new(),
        vec![lib_target(&package_name.replace('-', "_"))],
    );
    metadata(
        root,
        vec![extension],
        vec![node(
            "pkg:malformed-preset",
            vec![node_dep("my_alias", package_name, "normal")],
        )],
    )
}

pub(crate) fn missing_library_metadata(package_name: &str) -> Metadata {
    let root = package(
        "binary-dep-preset",
        ROOT_MANIFEST,
        Value::Null,
        json!({}),
        vec![dependency(
            package_name,
            Some("my_alias"),
            false,
            "normal",
        )],
        vec![bin_target("binary_dep_preset")],
    );
    let manifest_path = format!("/fixtures/{package_name}/Cargo.toml");
    let extension = package(
        package_name,
        &manifest_path,
        json!({ "rcode": {} }),
        json!({}),
        Vec::new(),
        vec![bin_target(&package_name.replace('-', "_"))],
    );
    metadata(
        root,
        vec![extension],
        vec![node(
            "pkg:binary-dep-preset",
            vec![node_dep("my_alias", package_name, "normal")],
        )],
    )
}
