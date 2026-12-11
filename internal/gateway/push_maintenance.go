package gateway

// OfflinePushRecord identifies an exact provider configuration without its
// callback credential, notification token, or destination credentials.
type OfflinePushRecord struct {
	Endpoint     string `json:"provider_endpoint"`
	UpstreamTask string `json:"provider_task_id"`
	Task         string `json:"task_id"`
	ID           string `json:"config_id"`
	RemoteID     string `json:"provider_config_id"`
	AuthorityID  string `json:"authority_id"`
	CredentialID string `json:"credential_id"`
}

func (r OfflinePushRecord) Valid() bool {
	return ValidateA2AHTTPS(r.Endpoint) == nil && r.Task != "" && r.UpstreamTask != "" && r.ID != "" && r.RemoteID != "" &&
		r.AuthorityID != "" && r.CredentialID != ""
}
