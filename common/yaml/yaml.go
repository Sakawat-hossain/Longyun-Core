// Package yaml provides a common entrance for YAML marshaling and unmarshalling.
package yaml

import (
	"bytes"

	"go.yaml.in/yaml/v3"
)

func Unmarshal(in []byte, out any) (err error) {
	if !bytes.Contains(in, []byte("short-id")) {
		return yaml.Unmarshal(in, out)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(in, &doc); err != nil {
		return err
	}
	preserveRealityIDs(&doc, false)
	return doc.Decode(out)
}

// Rewrite the scalar tag before decoding a numeric-looking hexadecimal ID.
// Reading the value back from an int/float would lose the original digits.
func preserveRealityIDs(node *yaml.Node, reality bool) {
	if node.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(node.Content); i += 2 {
			key, value := node.Content[i].Value, node.Content[i+1]
			if reality && key == "short-id" && value.Kind == yaml.ScalarNode &&
				(value.ShortTag() == "!!float" || value.ShortTag() == "!!int") {
				value.Tag = "!!str"
			}
			preserveRealityIDs(value, key == "reality-opts")
		}
		return
	}
	for _, child := range node.Content {
		preserveRealityIDs(child, false)
	}
}

func Marshal(in any) (out []byte, err error) {
	return yaml.Marshal(in)
}
