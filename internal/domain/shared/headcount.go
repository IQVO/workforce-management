package shared

// PathHeadcount is the number of people one site has on one path: a count,
// never a list of people (ADR 0049).
type PathHeadcount struct {
	SiteCode SiteCode
	PathId   PathId
	// Working excludes people on a break; OnBreak counts exactly those.
	Working int
	OnBreak int
}
