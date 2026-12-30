//! Rules that need more than one value, or an explanation.

use super::*;
use crate::kafka::props;
use std::net::IpAddr;

pub(super) fn validate(c: &Config, memory_limit: u64) -> Vec<Finding> {
    let mut out = Vec::new();
    required(c, &mut out);
    policies(c, &mut out);
    dispatch(c, memory_limit, &mut out);
    if c.observability.bind_address.parse::<IpAddr>().is_err()
        && !c.observability.bind_address.eq_ignore_ascii_case("localhost")
    {
        out.push(Finding::error("observability.bind-address", "must be an IP address (0.0.0.0, 127.0.0.1, ::1) or localhost."));
    }
    if c.checks.outage_check == CheckMode::Skip {
        out.push(Finding::error("startup-checks.outage-check", "must be FAIL or WARN; this check cannot be skipped."));
    }
    let timeout = c.kafka.transaction_timeout.as_millis();
    if !(1_000..=i32::MAX as u128).contains(&timeout) {
        out.push(Finding::error("kafka.transactions.timeout", "must be between PT1S and 2147483647 ms."));
    }
    for (path, properties) in c.property_maps() {
        props::check(path, properties, &mut out);
    }
    if c.property_maps().iter().all(|(_, p)| !p.0.contains_key("bootstrap.servers") && !p.0.contains_key("metadata.broker.list")) {
        out.push(Finding::error("kafka.properties.bootstrap.servers", "required: the brokers to connect to."));
    }
    out
}

fn required(c: &Config, out: &mut Vec<Finding>) {
    let mut need = |value: &str, path: &str, why: &str| {
        if value.trim().is_empty() {
            out.push(Finding::error(path, format!("required: {why}")));
        }
    };
    need(&c.application_id, "application-id", "names the consumer groups, transactional ids and default tracker topic.");
    need(
        &c.instance_id,
        "instance-id",
        "a stable id for this deployment slot, such as a StatefulSet ordinal. It keeps transactional ids and \
         group.instance.id the same across restarts. Set 'random' to opt in to a new id on every start.",
    );
    need(&c.route.source, "route.source.topic", "the topic to read records from.");
    need(&c.route.destination, "route.destination.topic", "the topic to relay records to.");
    if c.roles.is_empty() {
        out.push(Finding::error("roles", "must name at least one of ingest, dispatch."));
    }
}

fn policies(c: &Config, out: &mut Vec<Finding>) {
    let dlq = [
        ("delay.on-malformed-header", c.delay.on_malformed_header == MalformedHeaderPolicy::Dlq),
        ("delay.on-over-max", c.delay.on_over_max == OverMaxPolicy::Dlq),
        ("dispatch.on-unfetchable-payload", c.dispatch.on_unfetchable == LossPolicy::Dlq),
        ("route.relay.on-unrelayable", c.route.on_unrelayable == LossPolicy::Dlq),
    ];
    if c.route.dlq.is_none() {
        for (path, _) in dlq.iter().filter(|(_, on)| *on) {
            out.push(Finding::error(*path, "policy DLQ (the default) needs route.dlq.topic."));
        }
    }
    let fail = [
        ("delay.on-malformed-header", c.delay.on_malformed_header == MalformedHeaderPolicy::Fail, "RELAY_IMMEDIATE"),
        ("delay.on-over-max", c.delay.on_over_max == OverMaxPolicy::Fail, "CLAMP"),
    ];
    for (path, _, other) in fail.iter().filter(|(_, on, _)| *on) {
        out.push(Finding::warning(
            *path,
            format!(
                "FAIL lets one crafted record stop the pipeline, and it stops again on every restart because the record \
                 stays at the committed offset. If untrusted producers can write to the source topic, use DLQ or {other}."
            ),
        ));
    }
}

fn dispatch(c: &Config, memory_limit: u64, out: &mut Vec<Finding>) {
    let d = &c.dispatch;
    if d.penalty_backoff_max < d.penalty_backoff {
        out.push(Finding::error("dispatch.fetch.penalty.backoff-max", "must be at least dispatch.fetch.penalty.backoff."));
    }

    const KEY: &str = "max.poll.interval.ms";
    let (path, configured) = match (c.kafka.tracker_consumer.0.get(KEY), c.kafka.properties.0.get(KEY)) {
        (Some(v), _) => ("kafka.tracker-consumer.properties", Some(v)),
        (None, v) => ("kafka.properties", v),
    };
    match configured.map_or(Some(300_000), |v| v.trim().parse::<u64>().ok().filter(|n| *n > 0)) {
        None => out.push(Finding::error(format!("{path}.{KEY}"), "must be a positive number of milliseconds.")),
        Some(interval) if d.drain_max_slice.as_millis() > u128::from(interval / 3) => out.push(Finding::error(
            "dispatch.drain.max-slice",
            format!(
                "must be at most a third of the tracker consumer's {KEY} ({} of {interval} ms), so that a long drain \
                 cannot cost the group membership.",
                interval / 3
            ),
        )),
        Some(_) => {}
    }

    let budget = memory_limit / MEMORY_BUDGET_DIVISOR;
    let cap = d.pending_cap(memory_limit) as u64;
    out.push(Finding::info(
        "dispatch.max-pending-total",
        format!("at most {cap} pending entries in memory; the index budget is {budget} bytes, half of the {memory_limit} byte memory limit."),
    ));
    let need = cap.saturating_mul(INDEX_BYTES_PER_ENTRY);
    if need > budget {
        out.push(Finding::warning(
            "dispatch.max-pending-total",
            format!("{cap} entries can take {need} bytes ({INDEX_BYTES_PER_ENTRY} each), more than the index budget of {budget} bytes. Lower it or raise the memory limit."),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::super::load;
    use std::collections::BTreeMap;

    fn render(extra: &[(&str, &str)]) -> (bool, String) {
        let mut env: BTreeMap<String, String> = [
            ("CESIUM_APPLICATION_ID", "a"),
            ("CESIUM_INSTANCE_ID", "i"),
            ("CESIUM_ROUTE__SOURCE__TOPIC", "s"),
            ("CESIUM_ROUTE__DESTINATION__TOPIC", "d"),
            ("CESIUM_ROUTE__DLQ__TOPIC", "q"),
            ("CESIUM_KAFKA__PROPERTIES__BOOTSTRAP_SERVERS", "b:1"),
        ]
        .iter()
        .chain(extra)
        .map(|(k, v)| ((*k).into(), (*v).into()))
        .collect();
        env.retain(|_, v| v != "-");
        match load("f", "", &env, 1 << 30) {
            Ok(l) => (true, l.report.render("config")),
            Err(r) => (false, r.render("config")),
        }
    }

    #[test]
    fn rules() {
        let rejected: &[(&[(&str, &str)], &str)] = &[
            (&[("CESIUM_APPLICATION_ID", " ")], "application-id: required"),
            (&[("CESIUM_ROLES", "")], "roles: must name"),
            (&[("CESIUM_ROUTE__DLQ__TOPIC", "-")], "4 error(s)"),
            (&[("CESIUM_DISPATCH__DRAIN__MAX_SLICE", "PT101S")], "drain.max-slice"),
            (&[("CESIUM_DISPATCH__DRAIN__MAX_SLICE", "PT50S"), ("CESIUM_KAFKA__PROPERTIES__MAX_POLL_INTERVAL_MS", "90000")], "30000 of 90000"),
            (&[("CESIUM_DISPATCH__FETCH__PENALTY__BACKOFF_MAX", "PT0.01S")], "backoff-max"),
            (&[("CESIUM_STARTUP_CHECKS__OUTAGE_CHECK", "SKIP")], "cannot be skipped"),
            (&[("CESIUM_OBSERVABILITY__BIND_ADDRESS", "example.com")], "bind-address"),
            (&[("CESIUM_KAFKA__PROPERTIES__BOOTSTRAP_SERVERS", "-")], "bootstrap.servers: required"),
            (&[("CESIUM_KAFKA__PROPERTIES__GROUP_ID", "x")], "kafka.properties.group.id"),
            (&[("CESIUM_KAFKA__ADMIN__PROPERTIES__NO_SUCH_KEY", "x")], "kafka.admin.properties.no.such.key"),
        ];
        for (env, part) in rejected {
            let (ok, text) = render(env);
            assert!(!ok && text.contains(part), "{env:?}: {text}");
        }
        let accepted: &[(&[(&str, &str)], &str)] = &[
            (&[], "0 warning(s)"),
            (&[("CESIUM_OBSERVABILITY__BIND_ADDRESS", "::1")], "0 warning(s)"),
            (&[("CESIUM_DISPATCH__MAX_PENDING_TOTAL", "99000000")], "Lower it or raise"),
            (&[("CESIUM_DELAY__ON_OVER_MAX", "fail")], "use DLQ or CLAMP"),
        ];
        for (env, part) in accepted {
            let (ok, text) = render(env);
            assert!(ok && text.contains(part), "{env:?}: {text}");
        }
    }
}
