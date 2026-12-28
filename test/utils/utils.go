/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package utils

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
)

const (
	prometheusOperatorVersion = "v0.77.1"
	prometheusOperatorURL     = "https://github.com/prometheus-operator/prometheus-operator/" +
		"releases/download/%s/bundle.yaml"

	certmanagerVersion = "v1.16.3"
	certmanagerURLTmpl = "https://github.com/cert-manager/cert-manager/releases/download/%s/cert-manager.yaml"
)

func warnError(err error) {
	_, _ = fmt.Fprintf(GinkgoWriter, "warning: %v\n", err)
}

// Run executes the provided command within this context
func Run(cmd *exec.Cmd) (string, error) {
	dir, _ := GetProjectDir()
	cmd.Dir = dir

	if err := os.Chdir(cmd.Dir); err != nil {
		_, _ = fmt.Fprintf(GinkgoWriter, "chdir dir: %s\n", err)
	}

	cmd.Env = append(os.Environ(), "GO111MODULE=on")
	command := strings.Join(cmd.Args, " ")
	_, _ = fmt.Fprintf(GinkgoWriter, "running: %s\n", command)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("%s failed with error: (%v) %s", command, err, string(output))
	}

	return string(output), nil
}

// InstallPrometheusOperator installs the prometheus Operator to be used to export the enabled metrics.
func InstallPrometheusOperator() error {
	url := fmt.Sprintf(prometheusOperatorURL, prometheusOperatorVersion)
	cmd := exec.Command("kubectl", "create", "-f", url)
	_, err := Run(cmd)
	return err
}

// UninstallPrometheusOperator uninstalls the prometheus
func UninstallPrometheusOperator() {
	url := fmt.Sprintf(prometheusOperatorURL, prometheusOperatorVersion)
	cmd := exec.Command("kubectl", "delete", "-f", url)
	if _, err := Run(cmd); err != nil {
		warnError(err)
	}
}

// IsPrometheusCRDsInstalled checks if any Prometheus CRDs are installed
// by verifying the existence of key CRDs related to Prometheus.
func IsPrometheusCRDsInstalled() bool {
	// List of common Prometheus CRDs
	prometheusCRDs := []string{
		"prometheuses.monitoring.coreos.com",
		"prometheusrules.monitoring.coreos.com",
		"prometheusagents.monitoring.coreos.com",
	}

	cmd := exec.Command("kubectl", "get", "crds", "-o", "custom-columns=NAME:.metadata.name")
	output, err := Run(cmd)
	if err != nil {
		return false
	}
	crdList := GetNonEmptyLines(output)
	for _, crd := range prometheusCRDs {
		for _, line := range crdList {
			if strings.Contains(line, crd) {
				return true
			}
		}
	}

	return false
}

// UninstallCertManager uninstalls the cert manager
func UninstallCertManager() {
	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	cmd := exec.Command("kubectl", "delete", "-f", url)
	if _, err := Run(cmd); err != nil {
		warnError(err)
	}
}

// InstallCertManager installs the cert manager bundle.
func InstallCertManager() error {
	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	cmd := exec.Command("kubectl", "apply", "-f", url)
	if _, err := Run(cmd); err != nil {
		return err
	}
	// Wait for cert-manager-webhook to be ready AND for cainjector to write
	// the caBundle into the webhook configurations.
	//
	// Waiting only for `condition=Available` is racy: the Deployment reports
	// Available before cainjector populates the caBundle, so the very next
	// apply of a Certificate/Issuer (which the operator's own kustomize
	// overlay contains) fails with
	// "x509: certificate signed by unknown authority".
	if !certManagerWebhookAvailable() {
		return fmt.Errorf("cert-manager webhook did not become ready (caBundle not injected)")
	}
	return nil
}

// IsCertManagerInstalled reports whether cert-manager is actually usable:
// its CRDs are established AND its webhook Deployment is available.
//
// Checking CRDs alone is not enough: `kubectl delete -f <bundle>` removes the
// Deployments but leaves the CRDs behind, so a CRD-only probe reports
// "already installed" while the webhook Service has no endpoints — and every
// Certificate/Issuer create then fails TLS verification.
func IsCertManagerInstalled() bool {
	return certManagerCRDsPresent() && certManagerWebhookAvailable()
}

// certManagerCRDsPresent checks for the cert-manager CRDs.
func certManagerCRDsPresent() bool {
	certManagerCRDs := []string{
		"certificates.cert-manager.io",
		"issuers.cert-manager.io",
		"clusterissuers.cert-manager.io",
		"certificaterequests.cert-manager.io",
		"orders.acme.cert-manager.io",
		"challenges.acme.cert-manager.io",
	}

	output, err := Run(exec.Command("kubectl", "get", "crds"))
	if err != nil {
		return false
	}
	crdList := GetNonEmptyLines(output)
	for _, crd := range certManagerCRDs {
		for _, line := range crdList {
			if strings.Contains(line, crd) {
				return true
			}
		}
	}
	return false
}

// webhookProbeManifest is a throwaway self-signed Issuer + Certificate used
// to exercise cert-manager's validating webhook for real.
const webhookProbeManifest = `apiVersion: cert-manager.io/v1
kind: Issuer
metadata:
  name: webhook-probe
  namespace: default
spec:
  selfSigned: {}
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: webhook-probe
  namespace: default
spec:
  secretName: webhook-probe-tls
  dnsNames:
    - webhook-probe.example.com
  issuerRef:
    name: webhook-probe
    kind: Issuer
`

// certManagerAdmissionWorks performs a genuine admission review against
// cert-manager's webhook by applying (and then removing) a throwaway
// Issuer + Certificate.
//
// Inspecting the caBundle is NOT enough. A caBundle left behind by an earlier
// install passes any length threshold while the freshly restarted webhook
// already serves a certificate signed by a different CA — the very next
// apply then fails with "x509: certificate signed by unknown authority"
// (observed on e2e run 4: `make deploy` died creating its Certificate).
// Only a real call proves the API server trusts the current serving cert.
func certManagerAdmissionWorks() bool {
	cmd := exec.Command("kubectl", "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(webhookProbeManifest)
	if out, err := cmd.CombinedOutput(); err != nil {
		_, _ = fmt.Fprintf(GinkgoWriter, "cert-manager webhook probe: %v: %s\n", err, out)
		return false
	}
	for _, resource := range []string{"certificate", "issuer", "secret"} {
		_ = exec.Command("kubectl", "delete", resource, "webhook-probe",
			"-n", "default", "--ignore-not-found=true", "--wait=false").Run()
	}
	return true
}

// certManagerWebhookAvailable waits for the webhook Deployment and then for
// the webhook to actually accept admission calls.
//
// Two races have to be closed here:
//   - the Deployment reports `Available` before cainjector starts, so the
//     caBundle can still be empty right after `kubectl wait`;
//   - a stale caBundle from a previous install passes any static check while
//     the new serving certificate is not signed by it yet — only a real
//     admission call distinguishes the two.
func certManagerWebhookAvailable() bool {
	if _, err := Run(exec.Command("kubectl", "wait", "deployment.apps/cert-manager-webhook",
		"--for", "condition=Available", "--namespace", "cert-manager", "--timeout", "5m")); err != nil {
		return false
	}

	for i := 0; i < 90; i++ {
		if certManagerAdmissionWorks() {
			return true
		}
		time.Sleep(2 * time.Second)
	}
	return false
}

// IsCertManagerCRDsInstalled is kept as an alias for the kubebuilder
// scaffold's naming.
func IsCertManagerCRDsInstalled() bool { return IsCertManagerInstalled() }

// kindClusterTool / kindClusterName are the defaults for the e2e cluster.
const (
	kindClusterTool = "kind"
	kindClusterName = "kind"
)

// LoadImageToKindClusterWithName loads a local docker image to the kind cluster
func LoadImageToKindClusterWithName(name string) error {
	cluster := kindClusterName
	if v, ok := os.LookupEnv("KIND_CLUSTER"); ok {
		cluster = v
	}
	kindOptions := []string{"load", "docker-image", name, "--name", cluster}
	cmd := exec.Command(kindClusterTool, kindOptions...)
	_, err := Run(cmd)
	return err
}

// LoadImageToCluster loads a locally built image into the e2e cluster,
// supporting both kind and k3d. The tool is taken from E2E_CLUSTER_TOOL
// (kind|k3d, default kind) and the cluster name from E2E_CLUSTER_NAME, so a
// single `make e2e-test` works on either vendor.
func LoadImageToCluster(name string) error {
	tool := os.Getenv("E2E_CLUSTER_TOOL")
	if tool == "" {
		tool = kindClusterTool
	}
	cluster := os.Getenv("E2E_CLUSTER_NAME")
	switch tool {
	case "k3d":
		if cluster == "" {
			cluster = "redis-operator-e2e"
		}
		cmd := exec.Command("k3d", "image", "import", name, "-c", cluster)
		_, err := Run(cmd)
		return err
	default:
		if cluster == "" {
			cluster = kindClusterName
		}
		cmd := exec.Command("kind", "load", "docker-image", name, "--name", cluster)
		_, err := Run(cmd)
		return err
	}
}

// EnsureDefaultStorageClass installs the rancher local-path provisioner when
// the cluster has no default StorageClass (kind ships without one; k3d/k3s
// already provides local-path). Pending PVCs would otherwise block every
// RedisCluster Pod forever.
func EnsureDefaultStorageClass() error {
	jsonpath := `jsonpath={range .items[*]}` +
		`{.metadata.annotations.storageclass\.kubernetes\.io/is-default-class}{"\n"}{end}`
	out, err := Run(exec.Command("kubectl", "get", "storageclass", "-o", jsonpath))
	if err == nil && strings.Contains(out, "true") {
		return nil
	}
	warnError(fmt.Errorf("no default StorageClass found; installing local-path provisioner"))
	install := exec.Command("kubectl", "apply", "-f",
		"https://raw.githubusercontent.com/rancher/local-path-provisioner/master/deploy/local-path-storage.yaml")
	if _, err := Run(install); err != nil {
		return fmt.Errorf("install local-path provisioner: %w", err)
	}
	wait := exec.Command("kubectl", "wait", "--for=condition=Available",
		"deployment/local-path-provisioner", "-n local-path-storage", "--timeout=3m")
	_, err = Run(wait)
	return err
}

// GetNonEmptyLines converts given command output string into individual objects
// according to line breakers, and ignores the empty elements in it.
func GetNonEmptyLines(output string) []string {
	var res []string
	elements := strings.Split(output, "\n")
	for _, element := range elements {
		if element != "" {
			res = append(res, element)
		}
	}

	return res
}

// GetProjectDir will return the directory where the project is
func GetProjectDir() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return wd, err
	}
	wd = strings.ReplaceAll(wd, "/test/e2e", "")
	return wd, nil
}

// UncommentCode searches for target in the file and remove the comment prefix
// of the target content. The target content may span multiple lines.
func UncommentCode(filename, target, prefix string) error {
	// false positive
	// nolint:gosec
	content, err := os.ReadFile(filename)
	if err != nil {
		return err
	}
	strContent := string(content)

	idx := strings.Index(strContent, target)
	if idx < 0 {
		return fmt.Errorf("unable to find the code %s to be uncomment", target)
	}

	out := new(bytes.Buffer)
	_, err = out.Write(content[:idx])
	if err != nil {
		return err
	}

	scanner := bufio.NewScanner(bytes.NewBufferString(target))
	if !scanner.Scan() {
		return nil
	}
	for {
		_, err := out.WriteString(strings.TrimPrefix(scanner.Text(), prefix))
		if err != nil {
			return err
		}
		// Avoid writing a newline in case the previous line was the last in target.
		if !scanner.Scan() {
			break
		}
		if _, err := out.WriteString("\n"); err != nil {
			return err
		}
	}

	_, err = out.Write(content[idx+len(target):])
	if err != nil {
		return err
	}
	// false positive
	// nolint:gosec
	return os.WriteFile(filename, out.Bytes(), 0644)
}
