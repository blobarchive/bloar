package p2p

import (
	"time"

	"github.com/blobarchive/bloar/metrics"
)

// AcknowledgedPublicationMetrics adapts identity-free lookup/publication
// observations to the process-wide bounded Prometheus contract.
type AcknowledgedPublicationMetrics struct {
	metrics *metrics.Metrics
}

func NewAcknowledgedPublicationMetrics(mx *metrics.Metrics) *AcknowledgedPublicationMetrics {
	return &AcknowledgedPublicationMetrics{metrics: mx}
}

func (m *AcknowledgedPublicationMetrics) ObservePeerLookup(observation PeerLookupObservation) {
	if m == nil || m.metrics == nil {
		return
	}
	m.metrics.EdgeIPNSPeerLookup(
		observation.Outcome,
		observation.Duration,
		observation.ReturnedPeers,
		observation.SelectedPeers,
	)
}

func (m *AcknowledgedPublicationMetrics) ObserveHarvestStarted() {
	if m != nil && m.metrics != nil {
		m.metrics.EdgeIPNSHarvestStarted()
	}
}

func (m *AcknowledgedPublicationMetrics) ObserveHarvestAge(age time.Duration) {
	if m != nil && m.metrics != nil {
		m.metrics.EdgeIPNSHarvestAge(age)
	}
}

func (m *AcknowledgedPublicationMetrics) ObserveHarvestFinished(observation PeerHarvestObservation) {
	if m != nil && m.metrics != nil {
		m.metrics.EdgeIPNSHarvestFinished(
			observation.Outcome,
			observation.Duration,
			observation.ReturnedPeers,
		)
	}
}

func (m *AcknowledgedPublicationMetrics) ObserveHarvestTimeout(age time.Duration) {
	if m != nil && m.metrics != nil {
		m.metrics.EdgeIPNSHarvestTimeout(age)
	}
}

func (m *AcknowledgedPublicationMetrics) ObserveHarvestBusy(age time.Duration) {
	if m != nil && m.metrics != nil {
		m.metrics.EdgeIPNSHarvestBusy(age)
	}
}

func (m *AcknowledgedPublicationMetrics) ObserveAcknowledgedPublication(
	observation AcknowledgedPublicationObservation,
) {
	if m == nil || m.metrics == nil {
		return
	}
	m.metrics.EdgeIPNSAcknowledgedPublication(
		observation.Outcome,
		observation.Selected,
		observation.Attempted,
		observation.Acknowledged,
		observation.Quorum,
	)
}

var _ AcknowledgedPublicationObserver = (*AcknowledgedPublicationMetrics)(nil)
