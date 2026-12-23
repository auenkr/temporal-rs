package metrics

// RustDefinition describes a metric to the generator of the Rust port.
type RustDefinition struct {
	Name, Description string
	Unit              MetricUnit
}

// RustDefinitions returns all registered metrics by name.
func RustDefinitions() map[string]RustDefinition {
	catalog, err := globalRegistry.buildCatalog()
	if err != nil {
		panic(err)
	}
	out := map[string]RustDefinition{}
	for name, d := range catalog {
		out[name] = RustDefinition{d.name, d.description, d.unit}
	}
	return out
}
