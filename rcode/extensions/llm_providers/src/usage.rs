//! Runtime-only provider quota aggregation and response-header observations.
//!
//! Spec: PROTO-API-05, LLM-API-01

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{LlmProvider, ProviderRegistry, ProviderUsageReport, ProviderUsageService, ProviderUsageSnapshot, UsageLimit, UsageScope, UsageStatus, UsageUnit};
use reqwest::header::HeaderMap;
use std::future::Future;

#[derive(Clone, Hash, PartialEq, Eq)]
struct FlightKey {
    provider_id: String,
    provider_ptr: usize,
    identity: Option<String>,
    identity_epoch: u64,
    refresh: bool,
}

struct Flight {
    result: tokio::sync::watch::Sender<Option<Option<ProviderUsageReport>>>,
}

#[derive(Default)]
struct Flights(Mutex<HashMap<FlightKey, Arc<Flight>>>);

struct FlightGuard<'a> {
    flights: &'a Flights,
    key: FlightKey,
    flight: Arc<Flight>,
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        let mut flights = self.flights.0.lock().unwrap_or_else(|e| e.into_inner());
        if flights.get(&self.key).is_some_and(|current| Arc::ptr_eq(current, &self.flight)) {
            flights.remove(&self.key);
        }
    }
}

impl Flights {
    async fn run<F, Fut>(&self, scope: &Scope, key: FlightKey, work: F) -> CoreResult<Option<ProviderUsageReport>>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = CoreResult<Option<ProviderUsageReport>>>,
    {
        loop {
            if scope.cancellation().is_cancelled() { return Err(rcode_core::CoreError::Cancelled); }
            let (flight, mut receiver, leader) = {
                let mut flights = self.0.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(flight) = flights.get(&key) {
                    (Arc::clone(flight), flight.result.subscribe(), false)
                } else {
                    let (sender, receiver) = tokio::sync::watch::channel(None);
                    let flight = Arc::new(Flight { result: sender });
                    flights.insert(key.clone(), Arc::clone(&flight));
                    (flight, receiver, true)
                }
            };
            if leader {
                let _guard = FlightGuard { flights: self, key: key.clone(), flight: Arc::clone(&flight) };
                let result = match scope.cancellation().run_until_cancelled(work()).await {
                    Some(result) => result?,
                    None => return Err(rcode_core::CoreError::Cancelled),
                };
                if scope.cancellation().is_cancelled() { return Err(rcode_core::CoreError::Cancelled); }
                flight.result.send_replace(Some(result.clone()));
                return Ok(result);
            }
            drop(flight);
            loop {
                if scope.cancellation().is_cancelled() { return Err(rcode_core::CoreError::Cancelled); }
                if let Some(result) = receiver.borrow_and_update().clone() { return Ok(result); }
                match scope.cancellation().run_until_cancelled(receiver.changed()).await {
                    None => return Err(rcode_core::CoreError::Cancelled),
                    Some(Err(_)) => break,
                    Some(Ok(())) => {}
                }
            }
        }
    }
}

struct Entry {
    provider: Weak<dyn LlmProvider>,
    identity: Option<String>,
    revision: u64,
    identity_epoch: u64,
    report: Option<ProviderUsageReport>,
    observed: Instant,
    from_headers: bool,
}

struct UsageService {
    config: rcode_core::ConfigStore,
    registry: Weak<ProviderRegistry>,
    entries: Mutex<HashMap<String, Entry>>,
    flights: Flights,
    permits: tokio::sync::Semaphore,
}

pub(crate) fn install(scope: &Scope, registry: &Arc<ProviderRegistry>) -> CoreResult<()> {
    registry.install_usage(Arc::new(UsageService {
        config: scope.config_store().clone(),
        registry: Arc::downgrade(registry),
        entries: Mutex::new(HashMap::new()),
        flights: Flights::default(),
        permits: tokio::sync::Semaphore::new(8),
    }))
}


fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis().min(u64::MAX as u128) as u64
}

impl UsageService {
    fn cache_ttl(&self) -> Duration {
        Duration::from_secs(self.config.current().raw_section(crate::CONFIG_NAMESPACE)
            .and_then(|section| section.get("usage_cache_secs"))
            .and_then(|value| value.as_u64()).unwrap_or(60))
    }

    fn view(&self, id: &str, provider: &Arc<dyn LlmProvider>, identity: &Option<String>) -> Option<(u64, u64, ProviderUsageReport, bool)> {
        if provider.usage_identity() != *identity { return None; }
        let registry = self.registry.upgrade()?;
        let ttl = self.cache_ttl();
        let result = registry.with_current_provider(id, provider, || {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let entry = entries.entry(id.to_owned()).or_insert_with(|| Entry {
                provider: Arc::downgrade(provider), identity: identity.clone(), revision: 1, identity_epoch: 1,
                report: None, observed: Instant::now(), from_headers: false,
            });
            if !entry.provider.upgrade().is_some_and(|p| Arc::ptr_eq(&p, provider)) || entry.identity != *identity {
                entry.provider = Arc::downgrade(provider);
                entry.identity = identity.clone();
                entry.revision = entry.revision.checked_add(1).expect("usage revision exhausted");
                entry.identity_epoch = entry.identity_epoch.checked_add(1).expect("usage identity epoch exhausted");
                entry.report = None;
                entry.from_headers = false;
            }
            let mut report = entry.report.clone().unwrap_or_else(|| ProviderUsageReport {
                provider_id: id.to_owned(), observed_at_ms: None, status: UsageStatus::Unsupported,
                limits: Vec::new(), diagnostic: None,
            });
            if report.status == UsageStatus::Ready && (ttl.is_zero() || entry.observed.elapsed() >= ttl
                || (!report.limits.is_empty() && report.limits.iter().all(|limit| limit.reset_at_ms.is_some_and(|reset| reset <= now_ms())))) {
                report.status = UsageStatus::Stale;
            }
            (entry.revision, entry.identity_epoch, report, entry.from_headers)
        })?;
        (provider.usage_identity() == *identity).then_some(result)
    }

    async fn query_one(&self, scope: &Scope, id: String, provider: Arc<dyn LlmProvider>, refresh: bool) -> CoreResult<Option<ProviderUsageReport>> {
        let identity = provider.usage_identity();
        let Some((_, identity_epoch, _, _)) = self.view(&id, &provider, &identity) else { return Ok(None); };
        let key = FlightKey { provider_id: id.clone(), provider_ptr: Arc::as_ptr(&provider) as *const () as usize, identity: identity.clone(), identity_epoch, refresh };
        let result = self.flights.run(scope, key, || self.query_one_inner(scope, &id, &provider, &identity, identity_epoch, refresh)).await?;
        if !self.view(&id, &provider, &identity).is_some_and(|(_, epoch, _, _)| epoch == identity_epoch) {
            return Ok(None);
        }
        Ok(result)
    }

    async fn query_one_inner(&self, scope: &Scope, id: &str, provider: &Arc<dyn LlmProvider>, identity: &Option<String>, identity_epoch: u64, refresh: bool) -> CoreResult<Option<ProviderUsageReport>> {
        let Some((revision, epoch, current, from_headers)) = self.view(id, provider, identity) else { return Ok(None); };
        if epoch != identity_epoch { return Ok(None); }
        if !refresh && current.status == UsageStatus::Ready { return Ok(Some(current)); }
        let _permit = scope.cancellation().run_until_cancelled(self.permits.acquire()).await
            .ok_or(rcode_core::CoreError::Cancelled)?
            .map_err(|_| crate::external("usage service is unavailable"))?;
        let result = provider.query_usage(scope).await;
        if scope.cancellation().is_cancelled() { return Err(rcode_core::CoreError::Cancelled); }
        if matches!(&result, Err(rcode_core::CoreError::Cancelled)) { return Err(rcode_core::CoreError::Cancelled); }
        if provider.usage_identity() != *identity { return Ok(None); }
        let now = now_ms();
        let report = match result {
            Ok(Some(limits)) => ProviderUsageReport { provider_id: id.to_owned(), observed_at_ms: Some(now), status: UsageStatus::Ready, limits: sanitize(limits), diagnostic: None },
            Ok(None) if from_headers => current.clone(),
            Ok(None) => ProviderUsageReport { provider_id: id.to_owned(), observed_at_ms: Some(now), status: UsageStatus::Unsupported, limits: Vec::new(), diagnostic: None },
            Err(error) if matches!(current.status, UsageStatus::Ready | UsageStatus::Stale) && current.observed_at_ms.is_some() => ProviderUsageReport { status: UsageStatus::Stale, diagnostic: Some(usage_diagnostic(&error)), ..current.clone() },
            Err(error) => ProviderUsageReport { provider_id: id.to_owned(), observed_at_ms: None, status: UsageStatus::Failed, limits: Vec::new(), diagnostic: Some(usage_diagnostic(&error)) },
        };
        let Some(registry) = self.registry.upgrade() else { return Ok(None); };
        let committed = registry.with_current_provider(id, provider, || {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let entry = entries.get_mut(id)?;
            if !entry.provider.upgrade().is_some_and(|p| Arc::ptr_eq(&p, provider)) || entry.identity != *identity { return None; }
            if entry.revision != revision { return Some(false); }
            if identity.is_some() && !self.cache_ttl().is_zero() {
                if !(from_headers && report == current) {
                    entry.revision = entry.revision.checked_add(1).expect("usage revision exhausted");
                    if report.status != UsageStatus::Stale { entry.observed = Instant::now(); }
                    entry.from_headers = false;
                    entry.report = Some(report.clone());
                }
            }
            Some(true)
        }).flatten();
        if provider.usage_identity() != *identity { return Ok(None); }
        match committed {
            Some(true) => Ok(Some(report)),
            Some(false) => Ok(self.view(id, provider, identity).map(|(_, _, report, _)| report)),
            None => Ok(None),
        }
    }
}

#[async_trait::async_trait]
impl ProviderUsageService for UsageService {
    fn begin_observation(&self, provider_id: &str, identity: &str) -> Option<u64> {
        if self.cache_ttl().is_zero() { return None; }
        let registry = self.registry.upgrade()?;
        let provider = registry.get(provider_id)?;
        let identity = Some(identity.to_owned());
        self.view(provider_id, &provider, &identity)?;
        registry.with_current_provider(provider_id, &provider, || {
            let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let entry = entries.get(provider_id)?;
            (entry.identity == identity && entry.provider.upgrade().is_some_and(|p| Arc::ptr_eq(&p, &provider)))
                .then_some(entry.identity_epoch)
        }).flatten()
    }

    fn observe(&self, provider_id: &str, identity: &str, epoch: u64, observed_at_ms: u64, observed_at: Instant, limits: Vec<UsageLimit>) {
        if self.cache_ttl().is_zero() { return; }
        let Some(registry) = self.registry.upgrade() else { return; };
        let Some(provider) = registry.get(provider_id) else { return; };
        if provider.usage_identity().as_deref() != Some(identity) { return; }
        let identity = Some(identity.to_owned());
        registry.with_current_provider(provider_id, &provider, || {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = entries.get_mut(provider_id) else { return; };
            if !entry.provider.upgrade().is_some_and(|p| Arc::ptr_eq(&p, &provider)) || entry.identity != identity || entry.identity_epoch != epoch
                || (entry.report.is_some() && entry.observed > observed_at) { return; }
            entry.revision = entry.revision.checked_add(1).expect("usage revision exhausted");
            entry.report = Some(ProviderUsageReport { provider_id: provider_id.to_owned(), observed_at_ms: Some(observed_at_ms), status: UsageStatus::Ready, limits: sanitize(limits), diagnostic: None });
            entry.observed = observed_at;
            entry.from_headers = true;
        });
    }

    fn evidence(&self, provider: &Arc<dyn LlmProvider>, model: &str, model_groups: &[String]) -> Option<rcode_protocol::UsageEvidence> {
        let identity = provider.usage_identity()?;
        let id = provider.id();
        let (revision, _, report, _) = self.view(id, provider, &Some(identity.clone()))?;
        if report.status != UsageStatus::Ready { return None; }
        let ttl_ms = u64::try_from(self.cache_ttl().as_millis()).ok()?;
        let mut expires = report.observed_at_ms?.checked_add(ttl_ms)?;
        let now = now_ms();
        if expires <= now { return None; }
        let mut limits = Vec::new();
        let mut ratio: Option<f64> = None;
        for limit in report.limits {
            let applicable = match &limit.scope {
                UsageScope::Account | UsageScope::Organization | UsageScope::Project => true,
                UsageScope::Model(target) => target == model,
                UsageScope::ModelGroup(target) => model_groups.iter().any(|group| group == target),
                UsageScope::Custom(_) => false,
            };
            if !applicable || limit.reset_at_ms.is_some_and(|reset| reset <= now) { continue; }
            if let Some(reset) = limit.reset_at_ms { expires = expires.min(reset); }
            if let Some(value) = remaining_fraction(&limit) { ratio = Some(ratio.map_or(value, |old| old.min(value))); }
            limits.push(limit);
        }
        if limits.is_empty() { return None; }
        Some(rcode_protocol::UsageEvidence { provider: Arc::clone(provider), identity, revision, limits, remaining_ratio: ratio, expires_at_ms: expires })
    }

    fn evidence_current(&self, evidence: &rcode_protocol::UsageEvidence) -> bool {
        if now_ms() >= evidence.expires_at_ms { return false; }
        self.view(evidence.provider.id(), &evidence.provider, &Some(evidence.identity.clone()))
            .is_some_and(|(revision, _, report, _)| revision == evidence.revision && report.status == UsageStatus::Ready)
    }

    fn snapshot(&self) -> ProviderUsageSnapshot {
        let Some(registry) = self.registry.upgrade() else { return ProviderUsageSnapshot::default(); };
        let mut providers: Vec<_> = registry.enabled_providers().into_iter().filter_map(|(id, provider)| {
            let identity = provider.usage_identity();
            self.view(&id, &provider, &identity).map(|(_, _, report, _)| report)
        }).collect();
        providers.sort_by(|a,b| a.provider_id.cmp(&b.provider_id));
        ProviderUsageSnapshot { providers }
    }
    async fn query(&self, scope: &Scope, provider_id: Option<&str>, refresh: bool) -> CoreResult<ProviderUsageSnapshot> {
        if scope.cancellation().is_cancelled() { return Err(rcode_core::CoreError::Cancelled); }
        let Some(registry) = self.registry.upgrade() else { return Err(crate::external("usage service is unavailable")); };
        let providers = registry.enabled_providers();
        if provider_id.is_some_and(|id| !providers.iter().any(|(name, _)| name == id)) { return Err(crate::external("provider is not enabled")); }
        let tasks = providers.into_iter().filter(|(id, _)| provider_id.map_or(true, |wanted| id == wanted)).map(|(id, provider)| self.query_one(scope, id, provider, refresh));
        let mut reports = Vec::new();
        for result in futures_util::future::join_all(tasks).await { if let Some(report) = result? { reports.push(report); } }
        if scope.cancellation().is_cancelled() { return Err(rcode_core::CoreError::Cancelled); }
        reports.sort_by(|a,b| a.provider_id.cmp(&b.provider_id));
        Ok(ProviderUsageSnapshot { providers: reports })
    }
}

fn usage_diagnostic(error: &rcode_core::CoreError) -> String {
    rcode_protocol::redact_upstream_diagnostic(&error.to_string(), &[], 8 * 1024)
        .filter(|reason| !reason.trim().is_empty())
        .unwrap_or_else(|| "Usage refresh failed".to_owned())
}

fn remaining_fraction(limit: &UsageLimit) -> Option<f64> {
    let valid = |value: f64| value.is_finite() && (0.0..=1.0).contains(&value);
    limit.remaining_ratio.filter(|value| valid(*value))
        .or_else(|| limit.used_ratio.filter(|value| valid(*value)).map(|value| 1.0 - value))
        .or_else(|| match (limit.remaining, limit.total) {
            (Some(remaining), Some(total)) if total > 0.0 => {
                let value = remaining / total;
                valid(value).then_some(value)
            }
            _ => None,
        })
}

fn sanitize(mut limits: Vec<UsageLimit>) -> Vec<UsageLimit> {
    for limit in &mut limits {
        for value in [&mut limit.total, &mut limit.used, &mut limit.remaining] {
            if value.is_some_and(|v| !v.is_finite() || v < 0.0) { *value = None; }
        }
        if limit.remaining_ratio.is_some_and(|v| !v.is_finite() || !(0.0..=1.0).contains(&v)) { limit.remaining_ratio = None; }
        if limit.used_ratio.is_some_and(|v| !v.is_finite() || !(0.0..=1.0).contains(&v)) { limit.used_ratio = None; }
    }
    limits
}

/// Parses only documented rate-limit fields; no response body or secret is retained.
pub(crate) fn observe_headers(headers: &HeaderMap) -> Vec<UsageLimit> {
    let mut limits = Vec::new();
    for (prefix, label, unit) in [("x-ratelimit", "Requests", UsageUnit::Requests), ("anthropic-ratelimit", "Requests", UsageUnit::Requests)] {
        for (suffix, unit, label) in [("requests", unit, label), ("tokens", UsageUnit::Tokens, "Tokens")] {
            let name = |field: &str| if prefix == "anthropic-ratelimit" { format!("{prefix}-{suffix}-{field}") } else { format!("{prefix}-{field}-{suffix}") };
            let number = |field: &str| headers.get(name(field).as_str()).and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<f64>().ok()).filter(|v| v.is_finite() && *v >= 0.0);
            let total = number("limit");
            let remaining = number("remaining");
            if total.is_some() || remaining.is_some() {
                let reset_at_ms = headers.get(name("reset").as_str()).and_then(|v| v.to_str().ok()).and_then(|value| {
                    if prefix == "anthropic-ratelimit" { parse_utc_timestamp(value) }
                    else { parse_reset_duration(value).and_then(|duration| now_ms().checked_add(duration)) }
                });
                limits.push(UsageLimit { id: format!("{prefix}-{suffix}"), label: label.into(), scope: UsageScope::Custom("unspecified".into()), unit, total, used: None, remaining, remaining_ratio: None, used_ratio: None, window_ms: None, reset_at_ms });
            }
        }
    }
    limits
}

fn parse_reset_duration(value: &str) -> Option<u64> {
    if value.is_empty() { return None; }
    let mut rest = value;
    let mut millis = 0u64;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(|c| c.is_ascii_digit()).count();
        if digits == 0 { return None; }
        let number: u64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let mut fraction = None;
        if let Some(after_dot) = rest.strip_prefix('.') {
            let digits = after_dot.bytes().take_while(|c| c.is_ascii_digit()).count();
            if digits == 0 || digits > 9 { return None; }
            fraction = Some((after_dot[..digits].parse::<u64>().ok()?, 10u64.checked_pow(digits as u32)?));
            rest = &after_dot[digits..];
        }
        let (factor, width) = if rest.starts_with("ms") { (1, 2) }
            else if rest.starts_with('s') { (1_000, 1) }
            else if rest.starts_with('m') { (60_000, 1) }
            else if rest.starts_with('h') { (3_600_000, 1) }
            else { return None; };
        millis = millis.checked_add(number.checked_mul(factor)?)?;
        if let Some((numerator, denominator)) = fraction {
            millis = millis.checked_add(numerator.checked_mul(factor)? / denominator)?;
        }
        rest = &rest[width..];
    }
    Some(millis)
}

fn parse_utc_timestamp(value: &str) -> Option<u64> {
    let bytes = value.as_bytes();
    if bytes.len() < 20 || bytes[4] != b'-' || bytes[7] != b'-' || bytes[10] != b'T'
        || bytes[13] != b':' || bytes[16] != b':' || *bytes.last()? != b'Z' { return None; }
    let number = |start: usize, end: usize| -> Option<i64> {
        let part = bytes.get(start..end)?;
        if !part.iter().all(u8::is_ascii_digit) { return None; }
        std::str::from_utf8(part).ok()?.parse().ok()
    };
    let mut year = number(0, 4)?;
    let month = number(5, 7)?;
    let day = number(8, 10)?;
    let hour = number(11, 13)?;
    let minute = number(14, 16)?;
    let second = number(17, 19)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 59 { return None; }
    let fraction = &value[19..value.len()-1];
    let millis = if fraction.is_empty() { 0 } else {
        let digits = fraction.strip_prefix('.')?;
        if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) { return None; }
        let mut ms = 0u64;
        for (i, digit) in digits.bytes().take(3).enumerate() { ms += u64::from(digit - b'0') * [100, 10, 1][i]; }
        ms
    };
    year -= i64::from(month <= 2);
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let adjusted_month = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * adjusted_month + 2) / 5 + day - 1;
    let days = era * 146097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719468;
    let seconds = days.checked_mul(86400)?.checked_add(hour * 3600 + minute * 60 + second)?;
    u64::try_from(seconds).ok()?.checked_mul(1000)?.checked_add(millis)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rcode_protocol::{LlmEventStream, LlmRequest, LlmResponse, ProviderDeclaration};

    #[derive(Clone)]
    enum Reply { Ready, Unsupported, Failed, Message(String), Cancelled }

    struct TestProvider {
        calls: AtomicUsize,
        reply: Mutex<Reply>,
        blocked: bool,
        release: tokio::sync::Notify,
        identity: Mutex<String>,
    }

    #[async_trait::async_trait]
    impl LlmProvider for TestProvider {
        fn id(&self) -> &str { "provider" }
        fn usage_identity(&self) -> Option<String> { Some(self.identity.lock().unwrap().clone()) }
        async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(crate::external("unused"))
        }
        async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> {
            Err(crate::external("unused"))
        }
        async fn query_usage(&self, _: &Scope) -> CoreResult<Option<Vec<UsageLimit>>> {
            let count = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if self.blocked { self.release.notified().await; }
            match &*self.reply.lock().unwrap() {
                Reply::Ready => Ok(Some(vec![UsageLimit {
                    id: "requests".into(), label: "Requests".into(), scope: UsageScope::Account,
                    unit: UsageUnit::Requests, total: Some(10.0), used: None,
                    remaining: Some(count as f64), remaining_ratio: None, used_ratio: None, window_ms: None, reset_at_ms: None,
                }])),
                Reply::Unsupported => Ok(None),
                Reply::Failed => Err(crate::external("upstream detail must not be exposed")),
                Reply::Message(message) => Err(crate::external(message.clone())),
                Reply::Cancelled => Err(rcode_core::CoreError::Cancelled),
            }
        }
    }

    fn fixture(cache_secs: u64, reply: Reply, blocked: bool) -> (Scope, Arc<ProviderRegistry>, Arc<TestProvider>) {
        let mut document = rcode_core::ConfigDocument::new();
        document.insert(crate::CONFIG_NAMESPACE.into(), serde_json::json!({ "usage_cache_secs": cache_secs }));
        let scope = Scope::new_root(document);
        let registry = Arc::new(ProviderRegistry::new(&scope));
        let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["provider".into()])).unwrap();
        registry.publish_initial().unwrap();
        let provider = Arc::new(TestProvider { calls: AtomicUsize::new(0), reply: Mutex::new(reply), blocked, release: tokio::sync::Notify::new(), identity: Mutex::new("identity".into()) });
        owner.replace_all(registry.generation(), vec![provider.clone()]).unwrap();
        install(&scope, &registry).unwrap();
        (scope, registry, provider)
    }

    #[tokio::test]
    async fn concurrent_queries_share_all_outcomes_without_timestamp_matching() {
        for (reply, status) in [(Reply::Ready, UsageStatus::Ready), (Reply::Unsupported, UsageStatus::Unsupported), (Reply::Failed, UsageStatus::Failed)] {
            let (scope, registry, provider) = fixture(0, reply, true);
            let service = registry.usage().unwrap();
            let first = service.query(&scope, Some("provider"), true);
            let second = service.query(&scope, Some("provider"), true);
            let release = async {
                tokio::task::yield_now().await;
                provider.release.notify_one();
            };
            let (first, second, ()) = tokio::join!(first, second, release);
            let first = first.unwrap();
            let second = second.unwrap();
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
            assert_eq!(first.providers[0].status, status);
            assert_eq!(first, second);
        }
    }

    #[tokio::test]
    async fn zero_ttl_returns_direct_results_but_never_reuses_them() {
        let (scope, registry, provider) = fixture(0, Reply::Ready, false);
        let service = registry.usage().unwrap();
        assert!(service.begin_observation("provider", "identity").is_none());
        service.observe("provider", "identity", 0, now_ms(), Instant::now(), vec![UsageLimit {
            id: "requests".into(), label: "Requests".into(), scope: UsageScope::Account,
            unit: UsageUnit::Requests, total: Some(10.0), used: None, remaining: Some(1.0),
            remaining_ratio: None, used_ratio: None, window_ms: None, reset_at_ms: None,
        }]);
        let first = service.query(&scope, Some("provider"), false).await.unwrap();
        assert_eq!(first.providers[0].status, UsageStatus::Ready);
        assert_eq!(first.providers[0].limits[0].remaining, Some(1.0));
        assert_eq!(service.snapshot().providers[0].status, UsageStatus::Unsupported);
        let second = service.query(&scope, Some("provider"), false).await.unwrap();
        assert_eq!(second.providers[0].status, UsageStatus::Ready);
        assert_eq!(second.providers[0].limits[0].remaining, Some(2.0));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancelled_leader_does_not_cancel_waiter() {
        let (root, registry, provider) = fixture(60, Reply::Ready, true);
        let leader = root.fork();
        let follower = root.fork();
        let service = registry.usage().unwrap();
        let first = service.query(&leader, Some("provider"), true);
        let second = service.query(&follower, Some("provider"), true);
        let release = async {
            tokio::task::yield_now().await;
            leader.cancel();
            tokio::task::yield_now().await;
            provider.release.notify_one();
        };
        let (first, second, ()) = tokio::join!(first, second, release);
        assert!(matches!(first, Err(rcode_core::CoreError::Cancelled)));
        assert_eq!(second.unwrap().providers[0].status, UsageStatus::Ready);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }


    #[tokio::test]
    async fn cancelled_follower_does_not_cancel_leader() {
        let (root, registry, provider) = fixture(60, Reply::Ready, true);
        let leader = root.fork();
        let follower = root.fork();
        let service = registry.usage().unwrap();
        let first = service.query(&leader, Some("provider"), true);
        let second = service.query(&follower, Some("provider"), true);
        tokio::pin!(first, second);
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        follower.cancel();
        provider.release.notify_one();
        assert_eq!(first.await.unwrap().providers[0].status, UsageStatus::Ready);
        assert!(matches!(second.await, Err(rcode_core::CoreError::Cancelled)));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn older_query_cannot_replace_newer_header_observation() {
        let (scope, registry, provider) = fixture(60, Reply::Ready, true);
        let service = registry.usage().unwrap();
        let pending = service.query(&scope, Some("provider"), true);
        let observation = async {
            tokio::task::yield_now().await;
            let epoch = service.begin_observation("provider", "identity").unwrap();
            service.observe("provider", "identity", epoch, now_ms(), Instant::now(), vec![UsageLimit {
                id: "requests".into(), label: "Requests".into(), scope: UsageScope::Account,
                unit: UsageUnit::Requests, total: Some(10.0), used: None, remaining: Some(9.0),
                remaining_ratio: None, used_ratio: None, window_ms: None, reset_at_ms: None,
            }]);
            provider.release.notify_one();
        };
        let (result, ()) = tokio::join!(pending, observation);
        assert_eq!(result.unwrap().providers[0].limits[0].remaining, Some(9.0));
        assert_eq!(service.snapshot().providers[0].limits[0].remaining, Some(9.0));
    }

    #[tokio::test]
    async fn same_millisecond_older_header_cannot_replace_newer() {
        let (_scope, registry, _provider) = fixture(60, Reply::Unsupported, false);
        let service = registry.usage().unwrap();
        let epoch = service.begin_observation("provider", "identity").unwrap();
        let stamp = now_ms();
        let newer = Instant::now();
        let older = newer.checked_sub(Duration::from_millis(1)).unwrap();
        let row = |remaining| UsageLimit {
            id: "requests".into(), label: "Requests".into(), scope: UsageScope::Account,
            unit: UsageUnit::Requests, total: Some(10.0), used: None, remaining: Some(remaining),
            remaining_ratio: None, used_ratio: None, window_ms: None, reset_at_ms: None,
        };
        service.observe("provider", "identity", epoch, stamp, newer, vec![row(8.0)]);
        service.observe("provider", "identity", epoch, stamp, older, vec![row(1.0)]);
        assert_eq!(service.snapshot().providers[0].limits[0].remaining, Some(8.0));
    }

    #[tokio::test]
    async fn routing_evidence_only_contains_applicable_unexpired_rows() {
        let (_scope, registry, provider) = fixture(60, Reply::Unsupported, false);
        let service = registry.usage().unwrap();
        let physical: Arc<dyn LlmProvider> = provider;
        let epoch = service.begin_observation("provider", "identity").unwrap();
        let row = |id: &str, scope: UsageScope, reset_at_ms, remaining_ratio| UsageLimit {
            id: id.into(), label: id.into(), scope, unit: UsageUnit::Requests,
            total: Some(10.0), used: None, remaining: Some(1.0), remaining_ratio,
            used_ratio: Some(0.8), window_ms: None, reset_at_ms,
        };
        let now = now_ms();
        service.observe("provider", "identity", epoch, now, Instant::now(), vec![
            row("matching", UsageScope::Model("model".into()), Some(now + 30_000), Some(0.6)),
            row("other-model", UsageScope::Model("other".into()), None, Some(0.0)),
            row("group", UsageScope::ModelGroup("group".into()), None, None),
            row("expired", UsageScope::Account, Some(now), Some(0.0)),
            row("unknown", UsageScope::Custom("unspecified".into()), None, Some(0.0)),
        ]);
        let evidence = service.evidence(&physical, "model", &["group".into()]).unwrap();
        assert_eq!(evidence.limits.iter().map(|limit| limit.id.as_str()).collect::<Vec<_>>(), vec!["matching", "group"]);
        assert!((evidence.remaining_ratio.unwrap() - 0.2).abs() < 1e-9);
        assert!(evidence.expires_at_ms <= now + 30_000);
        assert!(service.evidence_current(&evidence));
    }
    #[tokio::test]
    async fn account_changes_and_new_observations_fence_evidence() {
        let (scope, registry, provider) = fixture(60, Reply::Ready, false);
        let service = registry.usage().unwrap();
        let physical: Arc<dyn LlmProvider> = provider.clone();
        service.query(&scope, Some("provider"), true).await.unwrap();
        let evidence = service.evidence(&physical, "model", &[]).unwrap();
        assert_eq!(evidence.remaining_ratio, Some(0.1));
        assert!(service.evidence_current(&evidence));
        let old_epoch = service.begin_observation("provider", "identity").unwrap();
        *provider.identity.lock().unwrap() = "other".into();
        assert_eq!(service.snapshot().providers[0].status, UsageStatus::Unsupported);
        *provider.identity.lock().unwrap() = "identity".into();
        assert_eq!(service.snapshot().providers[0].status, UsageStatus::Unsupported);
        service.observe("provider", "identity", old_epoch, now_ms(), Instant::now(), evidence.limits.clone());
        assert_eq!(service.snapshot().providers[0].status, UsageStatus::Unsupported);
        assert!(!service.evidence_current(&evidence));
        assert!(service.evidence(&physical, "model", &[]).is_none());
    }

    #[test]
    fn observes_documented_headers_without_assuming_account_scope() {
        let mut headers = HeaderMap::new();
        headers.insert("x-ratelimit-limit-requests", "20".parse().unwrap());
        headers.insert("x-ratelimit-remaining-requests", "0".parse().unwrap());
        headers.insert("x-ratelimit-reset-requests", "1m2s".parse().unwrap());
        headers.insert("anthropic-ratelimit-tokens-limit", "1000".parse().unwrap());
        headers.insert("anthropic-ratelimit-tokens-remaining", "50".parse().unwrap());
        headers.insert("anthropic-ratelimit-tokens-reset", "2024-01-01T00:00:00Z".parse().unwrap());
        let limits = observe_headers(&headers);
        assert_eq!(limits.len(), 2);
        assert_eq!(limits[0].remaining, Some(0.0));
        assert!(limits[0].reset_at_ms.is_some());
        assert_eq!(limits[1].reset_at_ms, Some(1_704_067_200_000));
        assert_eq!(limits[1].scope, UsageScope::Custom("unspecified".into()));
    }

    #[tokio::test]
    async fn usage_failure_projects_redacted_reason_and_retains_stale_evidence() {
        let message = "api_key=sk-secret-value model=kimi-k2 request_id=req-123 https://user:pw@example.com/v1 quota exceeded";
        let (scope, registry, provider) = fixture(60, Reply::Ready, false);
        let service = registry.usage().unwrap();
        let ready = service.query(&scope, Some("provider"), true).await.unwrap();
        assert_eq!(ready.providers[0].status, UsageStatus::Ready);

        *provider.reply.lock().unwrap() = Reply::Message(message.into());
        let stale = service.query(&scope, Some("provider"), true).await.unwrap();
        let report = &stale.providers[0];
        assert_eq!(report.status, UsageStatus::Stale);
        assert_eq!(report.limits, ready.providers[0].limits);
        assert_eq!(report.observed_at_ms, ready.providers[0].observed_at_ms);
        let expected = rcode_protocol::redact_upstream_diagnostic(&crate::external(message).to_string(), &[], 8 * 1024).unwrap();
        assert_eq!(report.diagnostic.as_deref(), Some(expected.as_str()));
        let diagnostic = report.diagnostic.as_deref().unwrap();
        assert!(!diagnostic.contains("sk-secret-value"));
        assert!(!diagnostic.contains("user:pw"));
        for preserved in ["kimi-k2", "req-123", "https://", "example.com", "quota exceeded"] {
            assert!(diagnostic.contains(preserved), "missing {preserved} in {diagnostic}");
        }
    }

    #[tokio::test]
    async fn usage_failure_fallback_failed_and_cancelled_outcomes() {
        let oversized = "x".repeat(65_537);
        let (scope, registry, provider) = fixture(60, Reply::Message(oversized), false);
        let service = registry.usage().unwrap();
        let failed = service.query(&scope, Some("provider"), true).await.unwrap();
        let report = &failed.providers[0];
        assert_eq!(report.status, UsageStatus::Failed);
        assert_eq!(report.observed_at_ms, None);
        assert!(report.limits.is_empty());
        assert_eq!(report.diagnostic.as_deref(), Some("Usage refresh failed"));

        assert_eq!(usage_diagnostic(&crate::external("  \t ")), "Usage refresh failed");

        *provider.reply.lock().unwrap() = Reply::Cancelled;
        assert!(matches!(
            service.query(&scope, Some("provider"), true).await,
            Err(rcode_core::CoreError::Cancelled)
        ));
        let snapshot = service.snapshot();
        assert_eq!(snapshot.providers[0].status, UsageStatus::Failed);
        assert_eq!(snapshot.providers[0].diagnostic.as_deref(), Some("Usage refresh failed"));
    }

    #[test]
    fn rejects_nonfinite_header_values() {
        let mut headers = HeaderMap::new();
        headers.insert("x-ratelimit-limit-tokens", "NaN".parse().unwrap());
        headers.insert("x-ratelimit-remaining-tokens", "-1".parse().unwrap());
        assert!(observe_headers(&headers).is_empty());
    }
}
