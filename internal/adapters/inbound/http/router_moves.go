package http

import (
	"net/http"
	"slices"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/claudioed/workforce-management/internal/adapters/inbound/http/page"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

type moveRecommendationResponse struct {
	RecommendationId string  `json:"recommendationId"`
	SiteCode         string  `json:"siteCode"`
	ShiftId          string  `json:"shiftId"`
	FromPathId       string  `json:"fromPathId"`
	ToPathId         string  `json:"toPathId"`
	Heads            int     `json:"heads"`
	Status           string  `json:"status"`
	CutoffAt         string  `json:"cutoffAt"`
	CreatedAt        string  `json:"createdAt"`
	ExpiresAt        string  `json:"expiresAt"`
	DecidedAt        *string `json:"decidedAt,omitempty"`
}

// sortableTime is fixed width, so its text order is time order.
const sortableTime = "2006-01-02T15:04:05.000000000Z"

func toMoveRecommendationResponse(m moverecommendation.Recommendation) moveRecommendationResponse {
	out := moveRecommendationResponse{
		RecommendationId: m.ID, SiteCode: string(m.SiteCode), ShiftId: m.ShiftId,
		FromPathId: string(m.From), ToPathId: string(m.To), Heads: m.Heads, Status: string(m.Status),
		CutoffAt:  m.CutoffAt.UTC().Format(time.RFC3339),
		CreatedAt: m.CreatedAt.UTC().Format(time.RFC3339),
		ExpiresAt: m.ExpiresAt.UTC().Format(time.RFC3339),
	}
	if m.DecidedAt != nil {
		at := m.DecidedAt.UTC().Format(time.RFC3339)
		out.DecidedAt = &at
	}
	return out
}

func movePosition(m moverecommendation.Recommendation) page.Position {
	return page.Position{Sort: m.CreatedAt.UTC().Format(sortableTime), ID: m.ID}
}

// listMoveRecommendations answers
// GET /sites/{siteCode}/shifts/{shiftId}/move-recommendations, oldest first. It
// is an empty list while the feature is off.
func (h *Handler) listMoveRecommendations(w http.ResponseWriter, r *http.Request) {
	limit, after, ok := pageParams(w, r)
	if !ok {
		return
	}
	var all []moverecommendation.Recommendation
	if h.MoveRecommendations != nil {
		var err error
		all, err = h.MoveRecommendations.List(r.Context(), shared.NewSiteCode(chi.URLParam(r, "siteCode")), chi.URLParam(r, "shiftId"))
		if err != nil {
			writeError(w, r, statusFor(err), err)
			return
		}
	}
	if after != nil {
		all = slices.DeleteFunc(all, func(m moverecommendation.Recommendation) bool {
			p := movePosition(m)
			return p.Sort < after.Sort || (p.Sort == after.Sort && p.ID <= after.ID)
		})
	}
	p := page.Of(all[:min(len(all), page.FetchSize(limit))], limit, movePosition)
	items := make([]moveRecommendationResponse, 0, len(p.Items))
	for _, m := range p.Items {
		items = append(items, toMoveRecommendationResponse(m))
	}
	writeJSON(w, http.StatusOK, page.Page[moveRecommendationResponse]{Items: items, NextCursor: p.NextCursor})
}

func (h *Handler) acceptMoveRecommendation(w http.ResponseWriter, r *http.Request) {
	h.decideMoveRecommendation(w, r, moverecommendation.Accepted)
}

func (h *Handler) dismissMoveRecommendation(w http.ResponseWriter, r *http.Request) {
	h.decideMoveRecommendation(w, r, moverecommendation.Dismissed)
}

// decideMoveRecommendation records the decision; it moves nobody.
func (h *Handler) decideMoveRecommendation(w http.ResponseWriter, r *http.Request, decision moverecommendation.Status) {
	if h.MoveRecommendations == nil {
		writeError(w, r, http.StatusNotFound, moverecommendation.ErrNotFound)
		return
	}
	m, err := h.MoveRecommendations.Execute(r.Context(), shared.NewSiteCode(chi.URLParam(r, "siteCode")),
		chi.URLParam(r, "shiftId"), chi.URLParam(r, "id"), decision)
	if err != nil {
		writeError(w, r, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, toMoveRecommendationResponse(m))
}
