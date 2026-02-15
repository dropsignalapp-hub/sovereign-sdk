use std::io::Write;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClusterUpdateFailureStage {
    GetClusterInfo,
    WriteClusterFile,
    Notify,
}

impl ClusterUpdateFailureStage {
    pub(crate) fn as_tag(self) -> &'static str {
        match self {
            Self::GetClusterInfo => "get_cluster_info",
            Self::WriteClusterFile => "write_cluster_file",
            Self::Notify => "notify",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClusterUpdateFailureKind {
    Db,
    Io,
    Notifier,
    Other,
}

impl ClusterUpdateFailureKind {
    pub(crate) fn as_tag(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::Io => "io",
            Self::Notifier => "notifier",
            Self::Other => "other",
        }
    }
}

#[derive(Debug)]
pub(crate) struct ClusterUpdateFailureMetric {
    pub stage: ClusterUpdateFailureStage,
    pub error_kind: ClusterUpdateFailureKind,
}

impl ClusterUpdateFailureMetric {
    pub(crate) fn new(
        stage: ClusterUpdateFailureStage,
        error_kind: ClusterUpdateFailureKind,
    ) -> Self {
        Self { stage, error_kind }
    }
}

impl sov_metrics::Metric for ClusterUpdateFailureMetric {
    fn measurement_name(&self) -> &'static str {
        "sov_proxy_cluster_update_failure"
    }

    fn serialize_for_telegraf(&self, buffer: &mut Vec<u8>) -> std::io::Result<()> {
        write!(
            buffer,
            "{},stage={},error_kind={} count=1",
            self.measurement_name(),
            self.stage.as_tag(),
            self.error_kind.as_tag(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::ClusterUpdateFailureKind;
    use super::ClusterUpdateFailureMetric;
    use super::ClusterUpdateFailureStage;
    use sov_metrics::Metric;

    #[test]
    fn serializes_cluster_update_failure_metric() {
        let metric = ClusterUpdateFailureMetric::new(
            ClusterUpdateFailureStage::Notify,
            ClusterUpdateFailureKind::Notifier,
        );
        let mut buffer = Vec::new();

        metric.serialize_for_telegraf(&mut buffer).unwrap();

        assert_eq!(
            String::from_utf8(buffer).unwrap(),
            "sov_proxy_cluster_update_failure,stage=notify,error_kind=notifier count=1"
        );
    }
}
