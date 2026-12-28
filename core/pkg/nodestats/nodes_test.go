package nodestats

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

func TestNodeSummary(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		body      string
		wantError bool
	}{
		{name: "success", status: http.StatusOK, body: `{"node":{"nodeName":"node-b","cpu":{"usageNanoCores":200}}}`},
		{name: "HTTP error", status: http.StatusInternalServerError, body: `server error`, wantError: true},
		{name: "invalid JSON", status: http.StatusOK, body: `{`, wantError: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				if req.Method != http.MethodGet {
					t.Errorf("unexpected request method: %s", req.Method)
				}
				w.Header().Set("Content-Type", "application/json")
				switch req.URL.Path {
				case "/api/v1/nodes/node-a/proxy/stats/summary":
					fmt.Fprint(w, `{"node":{"nodeName":"node-a","cpu":{"usageNanoCores":100}}}`)
				case "/api/v1/nodes/node-b/proxy/stats/summary":
					w.WriteHeader(c.status)
					fmt.Fprint(w, c.body)
				default:
					t.Errorf("unexpected request path: %s", req.URL.Path)
					http.NotFound(w, req)
				}
			}))
			defer server.Close()

			cache := &clustercache.MockClusterCache{Nodes: []*clustercache.Node{
				{Name: "node-a", Status: v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}}},
				{Name: "node-b", Status: v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}}},
				{Name: "no-ready-condition"},
			}}
			transport := &http.Transport{}
			defer transport.CloseIdleConnections()
			config := NewNodeClientConfig("cluster-one", 2, transport, "", "", NodeClientProxyConfig{
				ForceKubeProxy: true,
				LocalProxy:     server.URL,
			})
			client := NewNodeStatsSummaryClient(cache, config, &rest.Config{Host: server.URL})
			summaries, err := client.GetNodeData()
			if (err != nil) != c.wantError {
				t.Fatalf("GetNodeData() error = %v, want error: %t", err, c.wantError)
			}
			if got := requests.Load(); got != 2 {
				t.Errorf("got %d requests, want 2", got)
			}
			want := map[string]uint64{"node-a": 100}
			if !c.wantError {
				want["node-b"] = 200
			}
			if len(summaries) != len(want) {
				t.Errorf("got %d summaries, want %d", len(summaries), len(want))
			}
			seen := make(map[string]bool)
			for _, summary := range summaries {
				if summary == nil {
					t.Error("received a nil summary")
					continue
				}
				name := summary.Node.NodeName
				cpu, ok := want[name]
				if !ok || seen[name] {
					t.Errorf("unexpected or duplicate summary for %q", name)
					continue
				}
				seen[name] = true
				if summary.Node.CPU == nil || summary.Node.CPU.UsageNanoCores == nil || *summary.Node.CPU.UsageNanoCores != cpu {
					t.Errorf("unexpected CPU summary for %q: %+v", name, summary.Node.CPU)
				}
			}
			for name := range want {
				if !seen[name] {
					t.Errorf("missing summary for %q", name)
				}
			}
		})
	}
}
