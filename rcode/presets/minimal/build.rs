use rcode_build::BuildOptions;

fn main() {
    rcode_build::generate_registry_with(&BuildOptions {
        excluded_packages: vec!["rcode-checkpoint-support".into()],
        ..Default::default()
    })
    .expect("generate extension registry");
}
