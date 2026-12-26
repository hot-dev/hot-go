package hot

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

// coverage maps every OpenAPI operation to the SDK method covering it, or ""
// for operations intentionally left out. "OrgEnv.<Resource>.<Method>" names a
// method on the environment view returned by Orgs.Env. Regenerate the
// fixture with:
//
//	go run ./internal/update-openapi
var coverage = map[string]string{
	"GET /v1/orgs":                                  "Orgs.List",
	"POST /v1/orgs":                                 "Orgs.Create",
	"GET /v1/orgs/{org_id}":                         "Orgs.Get",
	"PATCH /v1/orgs/{org_id}":                       "Orgs.Update",
	"GET /v1/orgs/{org_id}/usage":                   "Orgs.Usage",
	"DELETE /v1/orgs/{org_id}/calls":                "Orgs.PurgeCalls",
	"GET /v1/orgs/{org_id}/envs":                    "Orgs.ListEnvs",
	"POST /v1/orgs/{org_id}/envs":                   "Orgs.CreateEnv",
	"GET /v1/orgs/{org_id}/envs/{env_id}":           "Orgs.GetEnv",
	"GET /v1/orgs/{org_id}/api-keys":                "Orgs.ListAPIKeys",
	"POST /v1/orgs/{org_id}/api-keys":               "Orgs.CreateAPIKey",
	"GET /v1/orgs/{org_id}/envs/{env_id}/api-keys":  "Orgs.ListEnvAPIKeys",
	"POST /v1/orgs/{org_id}/envs/{env_id}/api-keys": "Orgs.CreateEnvAPIKey",
	"GET /v1/orgs/{org_id}/envs/{env_id}/builds":    "OrgEnv.Builds.List",
	"GET /v1/orgs/{org_id}/envs/{env_id}/projects":  "OrgEnv.Projects.List",
	"GET /v1/api-keys/{key_id}":                     "APIKeys.Get",
	"PATCH /v1/api-keys/{key_id}":                   "APIKeys.Update",
	"DELETE /v1/api-keys/{key_id}":                  "APIKeys.Revoke",
	"POST /v1/api-keys/{key_id}/rotate":             "APIKeys.Rotate",

	// Public health endpoint; does not send an Authorization header.
	"GET /status": "Status",

	"GET /v1/projects":                                     "Projects.List",
	"POST /v1/projects":                                    "Projects.Create",
	"GET /v1/projects/{project_id_or_slug}":                "Projects.Get",
	"PATCH /v1/projects/{project_id_or_slug}":              "Projects.Update",
	"DELETE /v1/projects/{project_id_or_slug}":             "Projects.Delete",
	"POST /v1/projects/{project_id_or_slug}/activate":      "Projects.Activate",
	"POST /v1/projects/{project_id_or_slug}/deactivate":    "Projects.Deactivate",
	"GET /v1/projects/{project_id_or_slug}/event-handlers": "Projects.EventHandlers",
	"GET /v1/projects/{project_id_or_slug}/schedules":      "Projects.Schedules",

	"GET /v1/builds": "Builds.List",
	"GET /v1/projects/{project_id_or_slug}/builds":                     "Builds.ListForProject",
	"POST /v1/projects/{project_id_or_slug}/builds":                    "Builds.Upload",
	"GET /v1/projects/{project_id_or_slug}/builds/deployed":            "Builds.Deployed",
	"GET /v1/projects/{project_id_or_slug}/builds/live":                "Builds.Live",
	"GET /v1/projects/{project_id_or_slug}/builds/{build_id}":          "Builds.Get",
	"GET /v1/projects/{project_id_or_slug}/builds/{build_id}/download": "Builds.Download",
	"POST /v1/projects/{project_id_or_slug}/builds/{build_id}/deploy":  "Builds.Deploy",

	"GET /v1/projects/{project_id_or_slug}/context":          "Context.List",
	"POST /v1/projects/{project_id_or_slug}/context":         "Context.Create",
	"PUT /v1/projects/{project_id_or_slug}/context/{key}":    "Context.Update",
	"DELETE /v1/projects/{project_id_or_slug}/context/{key}": "Context.Delete",

	"GET /v1/runs":                      "Runs.List",
	"GET /v1/runs/stats":                "Runs.Stats",
	"GET /v1/runs/{run_id}":             "Runs.Get",
	"GET /v1/runs/{run_id}/subscribe":   "Runs.Subscribe",
	"DELETE /v1/runs/{run_id}/calls":    "Runs.PurgeCalls",
	"POST /v1/runs/{run_id}/cancel":     "Runs.Cancel",
	"GET /v1/tasks/{task_id}":           "Tasks.Get",
	"GET /v1/tasks/{task_id}/subscribe": "Tasks.Subscribe",

	"POST /v1/events":                "Events.Publish",
	"GET /v1/events":                 "Events.List",
	"GET /v1/events/{event_id}":      "Events.Get",
	"GET /v1/events/{event_id}/runs": "Events.GetRuns",

	"POST /v1/sessions":                "Sessions.Create",
	"GET /v1/sessions":                 "Sessions.List",
	"DELETE /v1/sessions":              "Sessions.RevokeAll",
	"DELETE /v1/sessions/{session_id}": "Sessions.Revoke",

	"POST /v1/service-keys":                    "ServiceKeys.Create",
	"GET /v1/service-keys":                     "ServiceKeys.List",
	"DELETE /v1/service-keys":                  "ServiceKeys.RevokeAll",
	"GET /v1/service-keys/{service_key_id}":    "ServiceKeys.Get",
	"PATCH /v1/service-keys/{service_key_id}":  "ServiceKeys.Update",
	"DELETE /v1/service-keys/{service_key_id}": "ServiceKeys.Revoke",

	"POST /v1/domains":                    "Domains.Create",
	"GET /v1/domains":                     "Domains.List",
	"GET /v1/domains/{domain_id}":         "Domains.Get",
	"DELETE /v1/domains/{domain_id}":      "Domains.Delete",
	"POST /v1/domains/{domain_id}/verify": "Domains.Verify",

	"GET /v1/env":           "Env.Get",
	"GET /v1/env/subscribe": "Env.Subscribe",
	"DELETE /v1/env/calls":  "Env.PurgeCalls",

	"GET /v1/org/usage": "Org.Usage",

	"GET /v1/streams/{stream_id}/subscribe":  "Streams.Subscribe",
	"POST /v1/streams/{stream_id}/subscribe": "Streams.SubscribePost",
	"POST /v1/streams/subscribe-with-event":  "Streams.SubscribeWithEvent",
	"DELETE /v1/streams/{stream_id}/calls":   "Streams.PurgeCalls",

	"GET /v1/files":                                   "Files.List",
	"GET /v1/files/{file_id}":                         "Files.Get",
	"DELETE /v1/files/{file_id}":                      "Files.Delete",
	"GET /v1/files/{file_id}/download":                "Files.Download",
	"PUT /v1/files/upload/{path}":                     "Files.Upload",
	"POST /v1/files/uploads":                          "Files.InitiateUpload",
	"PUT /v1/files/uploads/{upload_id}/{part_number}": "Files.UploadPart",
	"POST /v1/files/uploads/{upload_id}/complete":     "Files.CompleteUpload",
	"DELETE /v1/files/uploads/{upload_id}":            "Files.AbortUpload",

	// Raw bytes of a spilled payload; needs an environment API key, so it is
	// on Client only and not on the Orgs.Env view.
	"GET /v1/blobs/{blob_ref_id}/download": "Blobs.Download",
}

func TestOpenAPIOperationsHaveSDKCoverageOrExplicitIgnore(t *testing.T) {
	payload, err := os.ReadFile("testdata/openapi-operations.json")
	if err != nil {
		t.Fatal(err)
	}
	var operations []struct {
		Method string `json:"method"`
		Path   string `json:"path"`
	}
	if err := json.Unmarshal(payload, &operations); err != nil {
		t.Fatal(err)
	}

	operationKeys := map[string]bool{}
	for _, operation := range operations {
		operationKeys[fmt.Sprintf("%s %s", operation.Method, operation.Path)] = true
	}

	for key := range coverage {
		if !operationKeys[key] {
			t.Errorf("coverage entry %q is not in the OpenAPI fixture", key)
		}
	}
	for key := range operationKeys {
		if _, ok := coverage[key]; !ok {
			t.Errorf("OpenAPI operation %q has no coverage entry", key)
		}
	}
}

func TestCoveredOperationsPointToExistingSDKMethods(t *testing.T) {
	client, err := NewClient(Config{Token: "test-token"})
	if err != nil {
		t.Fatal(err)
	}

	for key, sdk := range coverage {
		if sdk == "" {
			continue
		}
		parts := strings.SplitN(sdk, ".", 2)
		if len(parts) == 1 {
			if !reflect.ValueOf(client).MethodByName(parts[0]).IsValid() {
				t.Errorf("%s -> %s: no method %q on Client", key, sdk, parts[0])
			}
			continue
		}
		var field reflect.Value
		if parts[0] == "OrgEnv" {
			parts = strings.SplitN(parts[1], ".", 2)
			field = reflect.ValueOf(client.Orgs.Env("org", "env")).Elem().FieldByName(parts[0])
		} else {
			field = reflect.ValueOf(client).Elem().FieldByName(parts[0])
		}
		if !field.IsValid() {
			t.Errorf("%s -> %s: no resource %q on Client", key, sdk, parts[0])
			continue
		}
		if !field.MethodByName(parts[1]).IsValid() {
			t.Errorf("%s -> %s: no method %q on %s", key, sdk, parts[1], parts[0])
		}
	}
}
