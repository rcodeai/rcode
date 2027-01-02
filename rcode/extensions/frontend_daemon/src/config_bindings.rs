use super::{
    parse_max_connections, parse_max_frame_bytes, parse_max_request_burst,
    parse_max_requests_per_second, parse_schedules, parse_transport_value, DaemonConfig,
    DaemonTransport, ScheduledTrigger, CONFIG_NAMESPACE, FRONTEND_CONFIG_NAMESPACE,
    TRANSPORT_COMPARATOR_ID,
};
use rcode_config_contract::{
    ApplyTiming, ArraySyntax, BindingGraph, BindingGraphError, BindingRegistry, Candidate, Compute,
    ConfigPresentationPayload, DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration,
    FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, InputSyntax,
    ValueCompletion,
    IntegerSyntax, MemberSelection, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax,
    OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch,
    PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent,
    SectionNull, UnknownFields,
    CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, ConfigSnapshot, CoreError,
    CoreResult, Scope,
};
use serde_json::Value;
use std::sync::Arc;


const TRANSPORT_FIELD: FieldKey = FieldKey::new("transport");
const MAX_CONNECTIONS_FIELD: FieldKey = FieldKey::new("max_connections");
const MAX_FRAME_BYTES_FIELD: FieldKey = FieldKey::new("max_frame_bytes");
const MAX_REQUESTS_PER_SECOND_FIELD: FieldKey = FieldKey::new("max_requests_per_second");
const MAX_REQUEST_BURST_FIELD: FieldKey = FieldKey::new("max_request_burst");
const SCHEDULES_FIELD: FieldKey = FieldKey::new("schedules");

const TRANSPORT_PATH: FieldPath = FieldPath::new(&["frontend", "daemon", "transport"]);
const MAX_CONNECTIONS_PATH: FieldPath =
    FieldPath::new(&["frontend", "daemon", "max_connections"]);
const MAX_FRAME_BYTES_PATH: FieldPath =
    FieldPath::new(&["frontend", "daemon", "max_frame_bytes"]);
const MAX_REQUESTS_PER_SECOND_PATH: FieldPath =
    FieldPath::new(&["frontend", "daemon", "max_requests_per_second"]);
const MAX_REQUEST_BURST_PATH: FieldPath =
    FieldPath::new(&["frontend", "daemon", "max_request_burst"]);
const SCHEDULES_PATH: FieldPath = FieldPath::new(&["frontend", "daemon", "schedules"]);

const TRANSPORT_DEFAULT: FactKey<DaemonTransport> =
    FactKey::new("frontend_daemon.transport.default");
const TRANSPORT_FINAL: FactKey<DaemonTransport> =
    FactKey::new("frontend_daemon.transport.final");
const MAX_CONNECTIONS_DEFAULT: FactKey<usize> =
    FactKey::new("frontend_daemon.max_connections.default");
const MAX_CONNECTIONS_FINAL: FactKey<usize> =
    FactKey::new("frontend_daemon.max_connections.final");
const MAX_FRAME_BYTES_DEFAULT: FactKey<usize> =
    FactKey::new("frontend_daemon.max_frame_bytes.default");
const MAX_FRAME_BYTES_FINAL: FactKey<usize> =
    FactKey::new("frontend_daemon.max_frame_bytes.final");
const MAX_REQUESTS_PER_SECOND_DEFAULT: FactKey<u32> =
    FactKey::new("frontend_daemon.max_requests_per_second.default");
const MAX_REQUESTS_PER_SECOND_FINAL: FactKey<u32> =
    FactKey::new("frontend_daemon.max_requests_per_second.final");
const MAX_REQUEST_BURST_DEFAULT: FactKey<u32> =
    FactKey::new("frontend_daemon.max_request_burst.default");
const MAX_REQUEST_BURST_FINAL: FactKey<u32> =
    FactKey::new("frontend_daemon.max_request_burst.final");
const SCHEDULES_DEFAULT: FactKey<Vec<ScheduledTrigger>> =
    FactKey::new("frontend_daemon.schedules.default");
const SCHEDULES_FINAL: FactKey<Vec<ScheduledTrigger>> =
    FactKey::new("frontend_daemon.schedules.final");

const APPLY_TRANSPORT: ApplyTiming = ApplyTiming::Restart;
const APPLY_MAX_CONNECTIONS: ApplyTiming = ApplyTiming::NextUse;
const APPLY_MAX_FRAME_BYTES: ApplyTiming = ApplyTiming::NextUse;
const APPLY_RATE_LIMITS: ApplyTiming = ApplyTiming::Immediate;
const APPLY_SCHEDULES: ApplyTiming = ApplyTiming::Immediate;

const MAX_CONNECTIONS_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.daemon.max_connections", MAX_CONNECTIONS_PATH);
const MAX_FRAME_BYTES_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.daemon.max_frame_bytes", MAX_FRAME_BYTES_PATH);
const MAX_REQUESTS_PER_SECOND_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.daemon.max_requests_per_second",
    MAX_REQUESTS_PER_SECOND_PATH,
);
const MAX_REQUEST_BURST_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.daemon.max_request_burst", MAX_REQUEST_BURST_PATH);
const TRANSPORT_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.daemon.transport", TRANSPORT_PATH);
const SCHEDULES_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.daemon.schedules", SCHEDULES_PATH);

#[cfg(unix)]
const TRANSPORT_MEMBER_SCHEMA: MemberSelection = MemberSelection::Fields(&[
    ("type", MemberSelection::Scalar),
    ("path", MemberSelection::Scalar),
    ("port", MemberSelection::Scalar),
]);
#[cfg(not(unix))]
const TRANSPORT_MEMBER_SCHEMA: MemberSelection = MemberSelection::Fields(&[
    ("type", MemberSelection::Scalar),
    ("port", MemberSelection::Scalar),
]);
const SCHEDULES_MEMBER_SCHEMA: MemberSelection =
    MemberSelection::Array(&MemberSelection::Fields(&[
        ("id", MemberSelection::Scalar),
        ("session_id", MemberSelection::Scalar),
        ("interval_secs", MemberSelection::Scalar),
        ("prompt", MemberSelection::Scalar),
        ("enabled", MemberSelection::Scalar),
    ]));

const POSITIVE_INTEGER: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(1), max: None, rule: Some("Must fit the platform integer range"),
});
const POSITIVE_U32: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(1), max: Some(u32::MAX as i64), rule: None,
});
const FRAME_SIZE: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        InputSyntax::Integer(&IntegerSyntax { min: Some(1024), max: None, rule: Some("Must fit the platform integer range") }),
        InputSyntax::ConstrainedString("Byte size with B, KB, MB, GB, TB, KiB, MiB, GiB, or TiB unit; at least 1024 bytes"),
    ],
    rule: None,
});
const INTERVAL: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        InputSyntax::Integer(&IntegerSyntax { min: Some(1), max: None, rule: None }),
        InputSyntax::ConstrainedString("Duration with ms, s, m, h, or d unit; exactly representable in seconds and at least one second"),
    ],
    rule: None,
});
const SCHEDULES_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::Object(&ObjectSyntax {
        fields: &[
            ObjectFieldSyntax { name: "id", required: true, syntax: InputSyntax::String },
            ObjectFieldSyntax {
                name: "session_id",
                required: true,
                syntax: InputSyntax::SuggestedString {
                    rule: "Target session identifier",
                    completion: ValueCompletion::Sessions,
                },
            },
            ObjectFieldSyntax { name: "interval_secs", required: true, syntax: INTERVAL },
            ObjectFieldSyntax { name: "prompt", required: true, syntax: InputSyntax::String },
            ObjectFieldSyntax { name: "enabled", required: true, syntax: InputSyntax::Bool },
        ],
        unknown_fields: UnknownFields::Ignore,
        rule: None,
    }),
    min_items: None, max_items: None, unique: false, rule: None,
});
const STDIO_SYNTAX: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &[ObjectFieldSyntax { name: "type", required: true, syntax: InputSyntax::Enum(&["stdio_ndjson"]) }],
    unknown_fields: UnknownFields::Ignore, rule: None,
});
const TCP_SYNTAX: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &[
        ObjectFieldSyntax { name: "type", required: true, syntax: InputSyntax::Enum(&["tcp_loopback"]) },
        ObjectFieldSyntax { name: "port", required: true, syntax: InputSyntax::Integer(&IntegerSyntax { min: Some(0), max: Some(65535), rule: None }) },
    ],
    unknown_fields: UnknownFields::Ignore, rule: None,
});
#[cfg(unix)]
const UNIX_SYNTAX: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &[
        ObjectFieldSyntax { name: "type", required: true, syntax: InputSyntax::Enum(&["unix_socket"]) },
        ObjectFieldSyntax { name: "path", required: true, syntax: InputSyntax::String },
    ],
    unknown_fields: UnknownFields::Ignore, rule: None,
});
#[cfg(unix)]
const TRANSPORT_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[STDIO_SYNTAX, TCP_SYNTAX, UNIX_SYNTAX], rule: None,
});
#[cfg(not(unix))]
const TRANSPORT_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[STDIO_SYNTAX, TCP_SYNTAX], rule: None,
});

#[derive(Clone)]
pub(crate) struct DaemonConfigBindings {
    registry: Arc<BindingRegistry>,
    owner: OwnerRegistration,
}

impl DaemonConfigBindings {
    pub(crate) fn register(
        scope: &Scope,
        context: &ConfigResolutionContext,
    ) -> CoreResult<Self> {
        let registry = scope
            .get_or_init_service::<BindingRegistry, _>(|| Arc::new(BindingRegistry::new()));
        let owner = registry.register_owner(OwnerDeclaration::new(
            "frontend_daemon",
            CONFIG_NAMESPACE,
            "frontend_daemon.config.validate",
            SectionAbsent::Defaults,
            SectionNull::Reject,
            PartialSection::FillFieldDefaults,
            UnknownFields::Ignore,
            vec![
                field_declaration(
                    TRANSPORT_FIELD,
                    TRANSPORT_PATH,
                    TRANSPORT_FINAL,
                    Some(TRANSPORT_DEFAULT),
                    FieldAbsent::DefaultFact,
                    APPLY_TRANSPORT,
                    Some(rcode_config_contract::RestartDeclaration {
                        path: TRANSPORT_PATH,
                        comparator_id: TRANSPORT_COMPARATOR_ID,
                        comparator: super::transport_comparator,
                    }),
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Sensitive,
                ),
                field_declaration(
                    MAX_CONNECTIONS_FIELD,
                    MAX_CONNECTIONS_PATH,
                    MAX_CONNECTIONS_FINAL,
                    Some(MAX_CONNECTIONS_DEFAULT),
                    FieldAbsent::DefaultFact,
                    APPLY_MAX_CONNECTIONS,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                field_declaration(
                    MAX_FRAME_BYTES_FIELD,
                    MAX_FRAME_BYTES_PATH,
                    MAX_FRAME_BYTES_FINAL,
                    Some(MAX_FRAME_BYTES_DEFAULT),
                    FieldAbsent::DefaultFact,
                    APPLY_MAX_FRAME_BYTES,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                field_declaration(
                    MAX_REQUESTS_PER_SECOND_FIELD,
                    MAX_REQUESTS_PER_SECOND_PATH,
                    MAX_REQUESTS_PER_SECOND_FINAL,
                    Some(MAX_REQUESTS_PER_SECOND_DEFAULT),
                    FieldAbsent::DefaultFact,
                    APPLY_RATE_LIMITS,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                field_declaration(
                    MAX_REQUEST_BURST_FIELD,
                    MAX_REQUEST_BURST_PATH,
                    MAX_REQUEST_BURST_FINAL,
                    Some(MAX_REQUEST_BURST_DEFAULT),
                    FieldAbsent::DefaultFact,
                    APPLY_RATE_LIMITS,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                field_declaration(
                    SCHEDULES_FIELD,
                    SCHEDULES_PATH,
                    SCHEDULES_FINAL,
                    Some(SCHEDULES_DEFAULT),
                    FieldAbsent::DefaultFact,
                    APPLY_SCHEDULES,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Sensitive,
                ),
            ],
        ));

        register_fact(&owner, TRANSPORT_DEFAULT, &context, &[], &[], default_transport)?;
        register_fact(
            &owner,
            TRANSPORT_FINAL,
            &context,
            &[TRANSPORT_FIELD],
            &[rcode_config_contract::InputDeclaration::required(
                TRANSPORT_DEFAULT,
            )],
            final_transport,
        )?;
        register_fact(
            &owner,
            MAX_CONNECTIONS_DEFAULT,
            &context,
            &[],
            &[],
            default_max_connections,
        )?;
        register_fact(
            &owner,
            MAX_CONNECTIONS_FINAL,
            &context,
            &[MAX_CONNECTIONS_FIELD],
            &[rcode_config_contract::InputDeclaration::required(
                MAX_CONNECTIONS_DEFAULT,
            )],
            final_max_connections,
        )?;
        register_fact(
            &owner,
            MAX_FRAME_BYTES_DEFAULT,
            &context,
            &[],
            &[],
            default_max_frame_bytes,
        )?;
        register_fact(
            &owner,
            MAX_FRAME_BYTES_FINAL,
            &context,
            &[MAX_FRAME_BYTES_FIELD],
            &[rcode_config_contract::InputDeclaration::required(
                MAX_FRAME_BYTES_DEFAULT,
            )],
            final_max_frame_bytes,
        )?;
        register_fact(
            &owner,
            MAX_REQUESTS_PER_SECOND_DEFAULT,
            &context,
            &[],
            &[],
            default_max_requests_per_second,
        )?;
        register_fact(
            &owner,
            MAX_REQUESTS_PER_SECOND_FINAL,
            &context,
            &[MAX_REQUESTS_PER_SECOND_FIELD],
            &[rcode_config_contract::InputDeclaration::required(
                MAX_REQUESTS_PER_SECOND_DEFAULT,
            )],
            final_max_requests_per_second,
        )?;
        register_fact(
            &owner,
            MAX_REQUEST_BURST_DEFAULT,
            &context,
            &[],
            &[],
            default_max_request_burst,
        )?;
        register_fact(
            &owner,
            MAX_REQUEST_BURST_FINAL,
            &context,
            &[MAX_REQUEST_BURST_FIELD],
            &[rcode_config_contract::InputDeclaration::required(
                MAX_REQUEST_BURST_DEFAULT,
            )],
            final_max_request_burst,
        )?;
        register_fact(&owner, SCHEDULES_DEFAULT, &context, &[], &[], default_schedules)?;
        register_fact(
            &owner,
            SCHEDULES_FINAL,
            &context,
            &[SCHEDULES_FIELD],
            &[rcode_config_contract::InputDeclaration::required(SCHEDULES_DEFAULT)],
            final_schedules,
        )?;

        for declaration in [
            PresentationDeclaration::new(
                TRANSPORT_PRESENTATION,
                "configure the daemon transport endpoint",
                [TRANSPORT_FINAL.id(), TRANSPORT_DEFAULT.id()],
                [TRANSPORT_FIELD],
            )
            .with_member_schema(TRANSPORT_MEMBER_SCHEMA)
            .with_syntax(TRANSPORT_SYNTAX)
            .with_guide(crate::guides::TRANSPORT_GUIDE),
            PresentationDeclaration::new(
                SCHEDULES_PRESENTATION,
                "configure periodic daemon session triggers",
                [SCHEDULES_FINAL.id(), SCHEDULES_DEFAULT.id()],
                [SCHEDULES_FIELD],
            )
            .with_member_schema(SCHEDULES_MEMBER_SCHEMA)
            .with_syntax(SCHEDULES_SYNTAX)
            .with_guide(crate::guides::SCHEDULES_GUIDE),
            PresentationDeclaration::new(
                MAX_CONNECTIONS_PRESENTATION,
                "limit simultaneous daemon client connections",
                [MAX_CONNECTIONS_FINAL.id(), MAX_CONNECTIONS_DEFAULT.id()],
                [MAX_CONNECTIONS_FIELD],
            )
            .with_syntax(POSITIVE_INTEGER)
            .with_guide(crate::guides::MAX_CONNECTIONS_GUIDE),
            PresentationDeclaration::new(
                MAX_FRAME_BYTES_PRESENTATION,
                "limit incoming daemon JSON-RPC frame size",
                [MAX_FRAME_BYTES_FINAL.id(), MAX_FRAME_BYTES_DEFAULT.id()],
                [MAX_FRAME_BYTES_FIELD],
            )
            .with_syntax(FRAME_SIZE)
            .with_guide(crate::guides::MAX_FRAME_BYTES_GUIDE),
            PresentationDeclaration::new(
                MAX_REQUESTS_PER_SECOND_PRESENTATION,
                "limit the per-connection daemon request rate",
                [
                    MAX_REQUESTS_PER_SECOND_FINAL.id(),
                    MAX_REQUESTS_PER_SECOND_DEFAULT.id(),
                ],
                [MAX_REQUESTS_PER_SECOND_FIELD],
            )
            .with_syntax(POSITIVE_U32)
            .with_guide(crate::guides::RATE_LIMITS_GUIDE),
            PresentationDeclaration::new(
                MAX_REQUEST_BURST_PRESENTATION,
                "limit the per-connection daemon request burst capacity",
                [MAX_REQUEST_BURST_FINAL.id(), MAX_REQUEST_BURST_DEFAULT.id()],
                [MAX_REQUEST_BURST_FIELD],
            )
            .with_syntax(POSITIVE_U32)
            .with_guide(crate::guides::RATE_LIMITS_GUIDE),
        ] {
            owner.register_presentation(declaration)?;
        }

        Ok(Self { registry, owner })
    }

    pub(crate) fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn evaluate(
        &self,
        graph: &BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<DaemonConfig> {
        let evaluation = self.owner.evaluation(graph, snapshot)?;
        Ok(DaemonConfig {
            transport: (*evaluation.get(&TRANSPORT_FINAL)?).clone(),
            max_connections: *evaluation.get(&MAX_CONNECTIONS_FINAL)?,
            max_frame_bytes: *evaluation.get(&MAX_FRAME_BYTES_FINAL)?,
            max_requests_per_second: *evaluation.get(&MAX_REQUESTS_PER_SECOND_FINAL)?,
            max_request_burst: *evaluation.get(&MAX_REQUEST_BURST_FINAL)?,
            schedules: (*evaluation.get(&SCHEDULES_FINAL)?).clone(),
        })
    }

    pub(crate) fn evaluate_snapshot(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<DaemonConfig> {
        let graph = self
            .verify()
            .map_err(|error| CoreError::Config(error.to_string()))?;
        self.evaluate(&graph, snapshot)
    }

    pub(crate) fn presentation_owner(&self) -> OwnerRegistration {
        self.owner.clone()
    }
}

pub(crate) fn register_presentation_hook(
    scope: &Scope,
    owner: OwnerRegistration,
) -> CoreResult<()> {
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        0,
        move |_scope, batch: &mut PresentationBatch| {
            let owner = owner.clone();
            Box::pin(async move {
                batch.for_owner(&owner, |payload| present_daemon_config(&owner, payload))?;
                Ok(rcode_core::HookOutcome::Continue)
            })
        },
    )
}

fn field_declaration<T>(
    key: FieldKey,
    path: FieldPath,
    final_value: FactKey<T>,
    default_value: Option<FactKey<T>>,
    absent: FieldAbsent,
    apply: ApplyTiming,
    restart: Option<rcode_config_contract::RestartDeclaration>,
    disclosure: DisclosurePolicy,
    persistence_sensitivity: PersistenceSensitivity,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_value.id(),
        default_value.map(|fact| fact.id()),
        absent,
        FieldNull::Reject,
        apply,
        restart,
        disclosure,
        persistence_sensitivity,
    )
}

fn register_fact<T: Send + Sync + 'static>(
    owner: &OwnerRegistration,
    key: FactKey<T>,
    context: &ConfigResolutionContext,
    raw_fields: &[FieldKey],
    inputs: &[rcode_config_contract::InputDeclaration],
    compute: Compute<T>,
) -> CoreResult<()> {
    let context = ConfigResolutionContext::new(context.home_dir().map(std::path::Path::to_path_buf));
    owner.register_fact(FactDeclaration::new(
        key,
        context,
        raw_fields.iter().copied(),
        inputs.iter().copied(),
        compute,
    ))
}

#[derive(Clone, Copy)]
enum RawField<'a> {
    SectionAbsent,
    Missing,
    Null,
    Present(&'a Value),
}

fn raw_field<'a>(
    document: &'a ConfigDocument,
    path: &FieldPath,
) -> CoreResult<RawField<'a>> {
    let section = super::daemon_section(document.get(FRONTEND_CONFIG_NAMESPACE))?;
    let Some(section) = section else {
        return Ok(RawField::SectionAbsent);
    };
    let section = section.as_object().ok_or_else(|| {
        CoreError::Config(format!(
            "invalid value for '{CONFIG_NAMESPACE}': invalid_type"
        ))
    })?;
    Ok(match section.get(path.segments()[2]) {
        Some(Value::Null) => RawField::Null,
        Some(value) => RawField::Present(value),
        None => RawField::Missing,
    })
}

fn with_raw_field<R>(
    candidate: &Candidate<'_>,
    field: &FieldKey,
    resolve: impl FnOnce(RawField<'_>) -> CoreResult<R>,
) -> CoreResult<R> {
    candidate.with_raw_field(field, |document, path| {
        resolve(raw_field(document, path)?)
    })
}

fn diagnostic_error(diagnostic: ConfigDiagnostic) -> CoreError {
    CoreError::Config(diagnostic.to_string())
}

fn invalid_field(field: FieldKey) -> CoreError {
    CoreError::Config(format!(
        "invalid value for '{CONFIG_NAMESPACE}.{}': invalid_value",
        field.name()
    ))
}

fn invalid_schedules() -> CoreError {
    CoreError::Config(format!(
        "invalid value for '{CONFIG_NAMESPACE}.schedules': invalid_value"
    ))
}


fn default_transport(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<DaemonTransport> {
    Ok(DaemonConfig::default().transport)
}

fn final_transport(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<DaemonTransport> {
    let default = inputs.get(&TRANSPORT_DEFAULT)?;
    with_raw_field(candidate, &TRANSPORT_FIELD, |field| match field {
        RawField::SectionAbsent | RawField::Missing => Ok((*default).clone()),
        RawField::Null => Err(invalid_field(TRANSPORT_FIELD)),
        RawField::Present(value) => {
            parse_transport_value(value, candidate.context()).map_err(diagnostic_error)
        }
    })
}

fn default_max_connections(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    Ok(DaemonConfig::default().max_connections)
}

fn final_max_connections(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    let default = inputs.get(&MAX_CONNECTIONS_DEFAULT)?;
    with_raw_field(candidate, &MAX_CONNECTIONS_FIELD, |field| match field {
        RawField::SectionAbsent | RawField::Missing => Ok(*default),
        RawField::Null => Err(invalid_field(MAX_CONNECTIONS_FIELD)),
        RawField::Present(value) => parse_max_connections(value).map_err(diagnostic_error),
    })
}

fn default_max_frame_bytes(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    Ok(DaemonConfig::default().max_frame_bytes)
}

fn final_max_frame_bytes(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    let default = inputs.get(&MAX_FRAME_BYTES_DEFAULT)?;
    with_raw_field(candidate, &MAX_FRAME_BYTES_FIELD, |field| match field {
        RawField::SectionAbsent | RawField::Missing => Ok(*default),
        RawField::Null => Err(invalid_field(MAX_FRAME_BYTES_FIELD)),
        RawField::Present(value) => parse_max_frame_bytes(value).map_err(diagnostic_error),
    })
}

fn default_max_requests_per_second(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<u32> {
    Ok(DaemonConfig::default().max_requests_per_second)
}

fn final_max_requests_per_second(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u32> {
    let default = inputs.get(&MAX_REQUESTS_PER_SECOND_DEFAULT)?;
    with_raw_field(candidate, &MAX_REQUESTS_PER_SECOND_FIELD, |field| match field {
        RawField::SectionAbsent | RawField::Missing => Ok(*default),
        RawField::Null => Err(invalid_field(MAX_REQUESTS_PER_SECOND_FIELD)),
        RawField::Present(value) => {
            parse_max_requests_per_second(value).map_err(diagnostic_error)
        }
    })
}

fn default_max_request_burst(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<u32> {
    Ok(DaemonConfig::default().max_request_burst)
}

fn final_max_request_burst(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u32> {
    let default = inputs.get(&MAX_REQUEST_BURST_DEFAULT)?;
    with_raw_field(candidate, &MAX_REQUEST_BURST_FIELD, |field| match field {
        RawField::SectionAbsent | RawField::Missing => Ok(*default),
        RawField::Null => Err(invalid_field(MAX_REQUEST_BURST_FIELD)),
        RawField::Present(value) => parse_max_request_burst(value).map_err(diagnostic_error),
    })
}

fn default_schedules(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<Vec<ScheduledTrigger>> {
    Ok(DaemonConfig::default().schedules)
}

fn final_schedules(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<ScheduledTrigger>> {
    let default = inputs.get(&SCHEDULES_DEFAULT)?;
    with_raw_field(candidate, &SCHEDULES_FIELD, |field| match field {
        RawField::SectionAbsent | RawField::Missing => Ok((*default).clone()),
        RawField::Null => Err(invalid_schedules()),
        RawField::Present(value) => parse_schedules(value).map_err(diagnostic_error),
    })
}

fn present_daemon_config(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    match key.name() {
        "frontend.daemon.transport" => push_scalar(
            owner,
            payload,
            TRANSPORT_PRESENTATION,
            TRANSPORT_FINAL,
            TRANSPORT_DEFAULT,
            TRANSPORT_FIELD,
            APPLY_TRANSPORT,
            project_transport,
        )?,
        "frontend.daemon.schedules" => push_scalar(
            owner,
            payload,
            SCHEDULES_PRESENTATION,
            SCHEDULES_FINAL,
            SCHEDULES_DEFAULT,
            SCHEDULES_FIELD,
            APPLY_SCHEDULES,
            project_schedules,
        )?,
        "frontend.daemon.max_connections" => push_scalar(
            owner,
            payload,
            MAX_CONNECTIONS_PRESENTATION,
            MAX_CONNECTIONS_FINAL,
            MAX_CONNECTIONS_DEFAULT,
            MAX_CONNECTIONS_FIELD,
            APPLY_MAX_CONNECTIONS,
            project_usize,
        )?,
        "frontend.daemon.max_frame_bytes" => push_scalar(
            owner,
            payload,
            MAX_FRAME_BYTES_PRESENTATION,
            MAX_FRAME_BYTES_FINAL,
            MAX_FRAME_BYTES_DEFAULT,
            MAX_FRAME_BYTES_FIELD,
            APPLY_MAX_FRAME_BYTES,
            project_usize,
        )?,
        "frontend.daemon.max_requests_per_second" => push_scalar(
            owner,
            payload,
            MAX_REQUESTS_PER_SECOND_PRESENTATION,
            MAX_REQUESTS_PER_SECOND_FINAL,
            MAX_REQUESTS_PER_SECOND_DEFAULT,
            MAX_REQUESTS_PER_SECOND_FIELD,
            APPLY_RATE_LIMITS,
            project_u32,
        )?,
        "frontend.daemon.max_request_burst" => push_scalar(
            owner,
            payload,
            MAX_REQUEST_BURST_PRESENTATION,
            MAX_REQUEST_BURST_FINAL,
            MAX_REQUEST_BURST_DEFAULT,
            MAX_REQUEST_BURST_FIELD,
            APPLY_RATE_LIMITS,
            project_u32,
        )?,
        _ => return Ok(()),
    }
    Ok(())
}

fn push_scalar<T: Send + Sync + 'static>(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
    key: PresentationKey,
    final_fact: FactKey<T>,
    default_fact: FactKey<T>,
    field_key: FieldKey,
    apply: ApplyTiming,
    project: fn(&T) -> SafeDisplayValue,
) -> CoreResult<()> {
    if payload.is_default_only() {
        let Some(default) = payload.evaluation(owner, &key, &default_fact)? else {
            return Ok(());
        };
        return payload.push(
            owner,
            PresentationRow::default_only(key, Some(project(default.as_ref()))),
        );
    }
    let Some(value) = payload.evaluation(owner, &key, &final_fact)? else {
        return Ok(());
    };
    let Some(default) = payload.evaluation(owner, &key, &default_fact)? else {
        return Ok(());
    };
    let field = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| *field.key() == field_key)
        .ok_or_else(|| CoreError::Config("daemon presentation metadata is invalid".to_string()))?;
    let source = payload.evidence().source(field);
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(Some(project(default.as_ref()))),
            Disclosure::Known(project(value.as_ref())),
            Disclosure::Known(apply),
            source,
        ),
    )
}

fn project_usize(value: &usize) -> SafeDisplayValue {
    SafeDisplayValue::integer(*value as u64)
}

fn project_u32(value: &u32) -> SafeDisplayValue {
    SafeDisplayValue::integer(u64::from(*value))
}

fn project_transport(value: &DaemonTransport) -> SafeDisplayValue {
    let mut entries = vec![("type".to_string(), SafeDisplayValue::string(match value {
        DaemonTransport::StdioNdjson => "stdio_ndjson",
        #[cfg(unix)]
        DaemonTransport::UnixSocket { .. } => "unix_socket",
        DaemonTransport::TcpLoopback { .. } => "tcp_loopback",
    }))];
    match value {
        DaemonTransport::StdioNdjson => {}
        #[cfg(unix)]
        DaemonTransport::UnixSocket { path } => {
            entries.push((
                "path".to_string(),
                SafeDisplayValue::string(path.to_string_lossy().into_owned()),
            ));
        }
        DaemonTransport::TcpLoopback { port } => {
            entries.push((
                "port".to_string(),
                SafeDisplayValue::integer(u64::from(*port)),
            ));
        }
    }
    SafeDisplayValue::inline_table(entries)
}

fn project_schedules(value: &Vec<ScheduledTrigger>) -> SafeDisplayValue {
    SafeDisplayValue::array(
        value
            .iter()
            .map(|trigger| {
                SafeDisplayValue::inline_table(vec![
                    (
                        "id".to_string(),
                        SafeDisplayValue::string(trigger.id.clone()),
                    ),
                    (
                        "session_id".to_string(),
                        SafeDisplayValue::string(trigger.session_id.clone()),
                    ),
                    (
                        "interval_secs".to_string(),
                        SafeDisplayValue::integer(trigger.interval_secs),
                    ),
                    (
                        "prompt".to_string(),
                        SafeDisplayValue::string(trigger.prompt.clone()),
                    ),
                    (
                        "enabled".to_string(),
                        SafeDisplayValue::boolean(trigger.enabled),
                    ),
                ])
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::{
        DaemonConfigBindings, SCHEDULES_MEMBER_SCHEMA, TRANSPORT_MEMBER_SCHEMA,
        SCHEDULES_SYNTAX, TRANSPORT_SYNTAX, FRAME_SIZE, POSITIVE_U32,
    };
    use rcode_config_contract::BindingRegistry;
    use rcode_core::{ConfigDocument, ConfigResolutionContext, Scope};

    #[test]
    fn transport_and_schedules_declare_known_member_schemas() {
        let scope = Scope::new_root(ConfigDocument::new());
        let context = ConfigResolutionContext::new(None);
        DaemonConfigBindings::register(&scope, &context).expect("register daemon bindings");
        let registry = scope
            .service::<BindingRegistry>()
            .expect("daemon binding registry");
        let metadata = registry
            .presentation_metadata()
            .expect("verified daemon presentation metadata");
        let find = |name: &str| {
            metadata
                .iter()
                .find(|item| item.key().name() == name)
                .expect("daemon presentation metadata")
        };
        let transport = find("frontend.daemon.transport");
        assert_eq!(transport.member_schema(), Some(&TRANSPORT_MEMBER_SCHEMA));
        assert!(transport.member_selection().is_none());
        let schedules = find("frontend.daemon.schedules");
        assert_eq!(schedules.member_schema(), Some(&SCHEDULES_MEMBER_SCHEMA));
        assert!(schedules.member_selection().is_none());
        // CQC-API-02: recursive input hints retain tagged variants and schedule members.
        assert_eq!(transport.syntax(), Some(TRANSPORT_SYNTAX));
        assert_eq!(schedules.syntax(), Some(SCHEDULES_SYNTAX));
        assert_eq!(find("frontend.daemon.max_frame_bytes").syntax(), Some(FRAME_SIZE));
        assert_eq!(find("frontend.daemon.max_request_burst").syntax(), Some(POSITIVE_U32));
    }
}
