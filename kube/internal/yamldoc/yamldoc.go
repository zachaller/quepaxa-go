// Package yamldoc decodes multi-document Kubernetes YAML for tests.
package yamldoc

import (
	"bufio"
	"bytes"
	"fmt"
	"io"

	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/yaml"
)

// Decode decodes a multi-document YAML file. Documents of kinds
// that client-go knows become typed objects; others (cert-manager's) are
// returned as maps.
func Decode(b []byte) ([]runtime.Object, []map[string]any, error) {
	var typed []runtime.Object
	var other []map[string]any
	r := utilyaml.NewYAMLReader(bufioReader(b))
	for {
		doc, err := r.Read()
		if err == io.EOF {
			return typed, other, nil
		}
		if err != nil {
			return nil, nil, err
		}
		if len(bytes.TrimSpace(doc)) == 0 {
			continue
		}
		obj, _, err := scheme.Codecs.UniversalDeserializer().Decode(doc, nil, nil)
		if err == nil {
			typed = append(typed, obj)
			continue
		}
		var m map[string]any
		if yerr := yaml.Unmarshal(doc, &m); yerr != nil {
			return nil, nil, fmt.Errorf("decoding manifest: %w", err)
		}
		if len(m) > 0 {
			other = append(other, m)
		}
	}
}

func bufioReader(b []byte) *bufio.Reader { return bufio.NewReader(bytes.NewReader(b)) }
