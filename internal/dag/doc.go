// Package dag defines workflow definitions and validates them as directed
// acyclic graphs.
//
// It is pure: no database, no clock, no I/O. A workflow is a list of task
// specs; an edge A -> B exists when B lists A in DependsOn ("B depends on A").
//
// Typical use at submission time:
//
//	wf, err := dag.Parse(body) // decode + Validate
//	if err != nil { /* 400 with err; *ValidationError carries details */ }
//	order, _ := wf.TopologicalOrder()
package dag
