package cloudevents

// Entity segments of this service's `type` attribute — the aggregate that
// raises the event, exactly as already catalogued in apis/asyncapi.yaml.
const (
	EntityShiftPlan          = "shiftplan"
	EntityAssociate          = "associate"
	EntityAssignment         = "assignment"
	EntityMoveRecommendation = "moverecommendation"
)

// Full CloudEvents `type` strings this service PUBLISHES. Consumers (this
// service's own analytics projector, and wes-work-planning for
// ShiftPlanCommitted) dispatch on these exact strings.
const (
	TypeShiftPlanCommitted    = "com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted"
	TypeShiftPlanProposed     = "com.warehouse.wes.workforce-management.shiftplan.ShiftPlanProposed"
	TypePathUnderstaffed      = "com.warehouse.wes.workforce-management.shiftplan.PathUnderstaffed"
	TypeAssociateShiftStarted = "com.warehouse.wes.workforce-management.associate.AssociateShiftStarted"
	TypeAssociateShiftEnded   = "com.warehouse.wes.workforce-management.associate.AssociateShiftEnded"
	TypeAssociateBreakStarted = "com.warehouse.wes.workforce-management.associate.AssociateBreakStarted"
	TypeAssociateBreakEnded   = "com.warehouse.wes.workforce-management.associate.AssociateBreakEnded"
	TypeAssociateCertified    = "com.warehouse.wes.workforce-management.associate.AssociateCertified"
	TypeLaborAssigned         = "com.warehouse.wes.workforce-management.assignment.LaborAssigned"
	TypeLaborReassigned       = "com.warehouse.wes.workforce-management.assignment.LaborReassigned"
	TypePathHeadcountSampled  = "com.warehouse.wes.workforce-management.assignment.PathHeadcountSampled"
	TypeLabourMoveRecommended = "com.warehouse.wes.workforce-management.moverecommendation.LabourMoveRecommended"
)

// Full CloudEvents `type` strings this service CONSUMES from other bounded
// contexts (fleet standard §4 cross-service table). Byte-identical to the
// producers' constants; never a short name, never a suffix match.
const (
	TypeProcessPathCreated      = "com.warehouse.wes.process-path-management.processpath.ProcessPathCreated"
	TypeProcessPathUpdated      = "com.warehouse.wes.process-path-management.processpath.ProcessPathUpdated"
	TypeProcessPathDeactivated  = "com.warehouse.wes.process-path-management.processpath.ProcessPathDeactivated"
	TypeTaskPerformanceRecorded = "com.warehouse.wes.labor-performance.performance.TaskPerformanceRecorded"
	// TypeLabourPlanCommitted is warehouse-planning's published labour
	// requirement per site, shift and path (its ADR 0023; consumed here by
	// ADR 0043). The only type the labour-plan consumer acts on.
	TypeLabourPlanCommitted = "com.warehouse.wes.warehouse-planning.labourplan.LabourPlanCommitted"
	// TypePathProjectionUpdated is warehouse-planning's per-path shift
	// projection (its ADR 0031), consumed by the labour-plan consumer only when
	// MOVE_RECOMMENDATIONS_ENABLED is true (ADR 0049).
	TypePathProjectionUpdated = "com.warehouse.wes.warehouse-planning.shiftprojection.PathProjectionUpdated"
	// TypeQualificationGranted and TypeQualificationRevoked are
	// workforce-scheduling's qualification facts (its ADR 0011, consumed here
	// by ADR 0047): subject and Kafka key = the associate id. Note the
	// producer's subdomain segment is wms, not wes. Those two are the only
	// types the qualification consumer acts on.
	TypeQualificationGranted = "com.warehouse.wms.workforce-scheduling.associate.QualificationGranted"
	TypeQualificationRevoked = "com.warehouse.wms.workforce-scheduling.associate.QualificationRevoked"
	// TypeWorkRulePolicyChanged is workforce-scheduling's work-rule policy of
	// a site (its ADR 0012, consumed here by ADR 0051): subject and Kafka key =
	// the site code. The producer's entity segment is one word, workrulepolicy.
	// It is the only type the work-rule consumer acts on.
	TypeWorkRulePolicyChanged = "com.warehouse.wms.workforce-scheduling.workrulepolicy.WorkRulePolicyChanged"
)
