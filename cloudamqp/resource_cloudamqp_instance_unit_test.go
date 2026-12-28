package cloudamqp

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/resource"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

// Unit tests for cloudamqp_instance and cloudamqp_vpc against a fake CloudAMQP API, for creates
// where waiting for the new resource to become ready fails.

type fakeCreateAPI struct {
	mu         sync.Mutex
	kind       string // "instances" or "vpcs"
	lastID     int
	existing   []int
	failPolls  int // 500 responses left for reads
	notReadyID int // this instance never becomes ready
}

func newFakeCreateAPI(t *testing.T, kind string) (*fakeCreateAPI, *httptest.Server) {
	fake := &fakeCreateAPI{kind: kind}
	server := httptest.NewServer(http.HandlerFunc(fake.handle))
	t.Cleanup(server.Close)
	return fake, server
}

func (f *fakeCreateAPI) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/api/plans":
		writeJSON(w, http.StatusOK, []map[string]any{{"name": "bunny-1", "backend": "rabbitmq"}})
		return
	case "/api/regions":
		writeJSON(w, http.StatusOK, []map[string]any{{"provider": "amazon-web-services", "region": "us-east-1"}})
		return
	case "/api/" + f.kind:
		f.lastID++
		f.existing = append(f.existing, f.lastID)
		writeJSON(w, http.StatusOK, map[string]any{"id": f.lastID})
		return
	}

	var id int
	_, _ = fmt.Sscanf(strings.TrimPrefix(r.URL.Path, "/api/"+f.kind+"/"), "%d", &id)
	index := slices.Index(f.existing, id)

	switch {
	case index < 0:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not found"})
	case r.Method == http.MethodDelete:
		f.existing = slices.Delete(f.existing, index, index+1)
		w.WriteHeader(http.StatusNoContent)
	case f.failPolls > 0:
		f.failPolls--
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal error"})
	case strings.HasSuffix(r.URL.Path, "/vpc-peering/info"):
		writeJSON(w, http.StatusOK, map[string]any{"name": "vpc-test"})
	case f.kind == "vpcs":
		writeJSON(w, http.StatusOK, map[string]any{
			"id": id, "name": "test", "region": "amazon-web-services::us-east-1", "subnet": "10.56.72.0/24",
		})
	default:
		body := map[string]any{
			"id": id, "name": "test", "plan": "bunny-1", "region": "amazon-web-services::us-east-1",
			"nodes": 1, "ready": id != f.notReadyID, "url": "amqps://user:password@test.rmq.cloudamqp.com/vhost",
		}
		if id != f.notReadyID {
			body["hostname_external"] = "test.rmq.cloudamqp.com"
			body["hostname_internal"] = "test.in.rmq.cloudamqp.com"
		}
		writeJSON(w, http.StatusOK, body)
	}
}

// checkExisting verifies which resources exist at CloudAMQP
func (f *fakeCreateAPI) checkExisting(want ...int) resource.TestCheckFunc {
	return func(_ *terraform.State) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if !slices.Equal(f.existing, want) {
			return fmt.Errorf("expected %s %v to exist, got %v", f.kind, want, f.existing)
		}
		return nil
	}
}

func createUnitTestConfig(baseURL, kind string) string {
	provider := fmt.Sprintf(`
provider "cloudamqp" {
  apikey  = "test"
  baseurl = %q
}
`, baseURL)
	if kind == "vpcs" {
		return provider + `
resource "cloudamqp_vpc" "test" {
  name   = "test"
  region = "amazon-web-services::us-east-1"
  subnet = "10.56.72.0/24"
  tags   = []
}
`
	}
	return provider + `
resource "cloudamqp_instance" "test" {
  name   = "test"
  plan   = "bunny-1"
  region = "amazon-web-services::us-east-1"
}
`
}

// A failed status poll keeps the new resource in state as tainted. The next apply replaces it, and
// destroy leaves nothing behind.
func TestCreate_FailedPollKeepsResourceInState(t *testing.T) {
	for kind, resourceName := range map[string]string{
		"instances": "cloudamqp_instance.test",
		"vpcs":      "cloudamqp_vpc.test",
	} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			fake, server := newFakeCreateAPI(t, kind)
			fake.failPolls = 1
			fake.notReadyID = 1
			config := createUnitTestConfig(server.URL, kind)

			resource.UnitTest(t, resource.TestCase{
				ProtoV5ProviderFactories: muxProviderFactories(http.DefaultClient),
				CheckDestroy:             fake.checkExisting(),
				Steps: []resource.TestStep{
					{
						Config:      config,
						ExpectError: regexp.MustCompile(`unexpected\s+status\s+code:\s+500`),
					},
					{
						Config: config,
						Check: resource.ComposeAggregateTestCheckFunc(
							fake.checkExisting(2),
							resource.TestCheckResourceAttr(resourceName, "id", "2"),
						),
					},
				},
			})
		})
	}
}
