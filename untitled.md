```yaml
  # ─── Validation failures ──────────────────────────────────────────────
  # validateValues is called on line 1 of deployment.yaml and aborts before the
  # configmap include, so only deployment.yaml needs to be in scope here.

  - it: rejects empty allowlist when devModeWildcard is false
    templates:
      - templates/deployment.yaml
    asserts:
      - failedTemplate:
          errorPattern: "rbac\\.allowlist must not be empty"

  - it: rejects wildcard apiGroups in allowlist
    templates:
      - templates/deployment.yaml
    set:
      rbac.allowlist:
        - apiGroups: ["*"]
          resources: ["configmaps"]
    asserts:
      - failedTemplate:
          errorPattern: "apiGroups contains"

  - it: rejects wildcard resources in allowlist
    templates:
      - templates/deployment.yaml
    set:
      rbac.allowlist:
        - apiGroups: [""]
          resources: ["*"]
    asserts:
      - failedTemplate:
          errorPattern: "resources contains"

  - it: rejects empty apiGroups array
    templates:
      - templates/deployment.yaml
    set:
      rbac.allowlist:
        - apiGroups: []
          resources: ["configmaps"]
    asserts:
      - failedTemplate:
          errorPattern: "apiGroups must not be empty"

  - it: rejects empty resources array
    templates:
      - templates/deployment.yaml
    set:
      rbac.allowlist:
        - apiGroups: [""]
          resources: []
    asserts:
      - failedTemplate:
          errorPattern: "resources must not be empty"

  - it: rejects devModeWildcard combined with a non-empty allowlist
    templates:
      - templates/deployment.yaml
    set:
      rbac.devModeWildcard: true
      rbac.allowlist:
        - apiGroups: [""]
          resources: ["configmaps"]
    asserts:
      - failedTemplate:
          errorPattern: "mutually exclusive"
```