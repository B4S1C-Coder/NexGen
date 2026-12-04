# Security Policy

## Report a vulnerability

Use **Report a vulnerability** in the repository’s [Security tab](https://github.com/B4S1C-Coder/NexGen/security) if available. If the option is unavailable, email the project contact at saksham2005mittal@gmail.com with the subject `NexGen security report`. Keep vulnerability details in the private conversation while maintainers investigate.

Include the affected service, revision, relevant configuration, and what access is needed to trigger the issue. Describe the expected behavior, what happened, and the impact. If possible, include a minimal example using synthetic logs or documents. Remove API keys, webhook URLs, personal information, and customer data from attachments.

Reports about shared schemas, container configuration, and data crossing service boundaries are welcome. For code under `legacy/`, identify the affected path and mention whether the same behavior occurs in the current service, if known.

## Protect a deployment

- **Network access.** The default Compose stack publishes service and datastore ports on the host and disables Elasticsearch security. Run it on a trusted development machine. For local-only access, bind published ports to loopback. Before sharing a deployment, restrict datastore access to the service network and put the console and APIs behind authentication and TLS.
- **Incident data.** Logs, runbooks, and investigation prompts can contain credentials or personal information. Use synthetic data for demos. Before enabling a hosted model or an alert webhook, confirm which evidence or alerts the destination may receive.
- **Credentials.** Keep real API keys and webhook URLs out of commits, screenshots, and reports. If a credential is exposed, revoke or rotate it at the provider, then update the deployment.
