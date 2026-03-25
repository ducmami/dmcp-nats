package server

type Options struct {
	ContextDir    string
	ActiveContext string
	AuditDir      string
	Transport     string
	ListenAddr    string
	Version       string
}

func DefaultOptions() *Options {
	return &Options{
		ContextDir: defaultContextDir(),
		AuditDir:   defaultAuditDir(),
		Transport:  "stdio",
		Version:    "v0.1.0",
	}
}

func defaultContextDir() string {
	return "contexts"
}

func defaultAuditDir() string {
	return "audit"
}
