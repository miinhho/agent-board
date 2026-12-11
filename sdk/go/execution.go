package agentboard

// Execution creates tasks, observes Runs and controls their lifecycle.
type Execution struct {
	Tasks Tasks
	Runs  Runs
	role  role
}
