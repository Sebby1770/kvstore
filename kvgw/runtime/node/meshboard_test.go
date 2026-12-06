package node

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// The control room shows every self-managing layer: each autonomy panel is
// on the page, and every endpoint it polls answers with JSON.
func TestMeshboardAutonomyPanels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMesh(t, 2)
		defer m.closeAll()
		m.leader()
		time.Sleep(time.Second)
		code, page := m.do("n1", "GET", "/mesh", "")
		if code != 200 {
			t.Fatalf("GET /mesh: %d", code)
		}
		for _, id := range []string{"p-foresight", "p-time", "p-pressure", "p-replica", "p-offload", "p-spec", "p-fabric",
			`id="rapply"`, `id="fget"`} {
			if !strings.Contains(page, id) {
				t.Errorf("control room lacks %s", id)
			}
		}
		for _, ep := range []string{"/mesh/foresight", "/mesh/time", "/mesh/pressure", "/replica", "/mesh/offload", "/mesh/spec", "/mesh/fabric"} {
			if !strings.Contains(page, "'"+ep+"'") {
				t.Errorf("control room never polls %s", ep)
			}
			code, body := m.do("n1", "GET", ep, "")
			if code != 200 || !(strings.HasPrefix(body, "{") || strings.HasPrefix(body, "[")) {
				t.Errorf("%s: %d %.80s", ep, code, body)
			}
		}
		// Self-contained: no scripts, styles, fonts or images from anywhere else
		// (links to peers' own control rooms are fine).
		for _, ext := range []string{`src="http`, `<link `, "@import", "url(http", "fetch('http"} {
			if strings.Contains(page, ext) {
				t.Errorf("the page loads something from outside the node: %q", ext)
			}
		}
	})
}
