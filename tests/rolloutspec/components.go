package rolloutspec

// ComponentName is one of the three Components of a service.
type ComponentName string

const (
	EngineComponent  ComponentName = "engine"
	DecoderComponent ComponentName = "decoder"
	RouterComponent  ComponentName = "router"
)

// caseComponents lists the Components in the order every count names them.
var caseComponents = []ComponentName{EngineComponent, DecoderComponent, RouterComponent}
