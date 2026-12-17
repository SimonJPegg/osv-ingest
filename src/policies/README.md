# policies

Rego policies, edited in the Django admin and evaluated by OPA. Policy definitions are stored in Postgres. Complex Rego policies have not been tested with this module.

## A policy

A `Policy` row holds a slug `name`, a description, an `enabled` flag and a Rego `body`. The body is rules only. It defines a `deny` set, and each member is a reason, returned as the policy wrote it. This is the seeded `block_malware`:

```rego
deny contains reason if {
    some v in input.vulnerabilities
    v.primary.source == "MAL"
    reason := {"vulnerability": v.id, "record": v.primary.id, "message": "malicious package"}
}
```

The system puts `package policies.<name>` on the line above before sending it to OPA (`rego.full_rego`). Authors can't pick a package, a body with its own `package` line is refused.

## A policy check

```mermaid
sequenceDiagram
    participant Caller
    participant E as evaluation
    participant PG as Postgres
    participant O as OPA

    Caller->>E: package or advisory, and its groups
    E->>PG: enabled policies
    PG-->>E: names and bodies
    E->>O: list policies
    O-->>E: what it holds
    E->>O: put the missing or changed, delete the extras
    break OPA unreachable
        E-->>Caller: raises OpaUnavailableError (503)
    end
    break an enabled policy doesn't compile
        E-->>Caller: raises PolicyBrokenError (500, names the policy)
    end
    loop each enabled policy, by name
        E->>O: deny, with strict-builtin-errors
        break runtime error in the policy
            E-->>Caller: raises PolicyFailedError (500, names the policy)
        end
        O-->>E: deny set, maybe empty
    end
    E-->>Caller: a verdict per policy, blocked if any denied
```

## Saving in the admin

```mermaid
sequenceDiagram
    participant Admin
    participant F as PolicyForm.clean
    participant O as OPA
    participant A as PolicyAdmin
    participant PG as Postgres

    Admin->>F: name, body
    break body has a package line
        F-->>Admin: form error
    end
    F->>O: put under scratch.<name>, then delete it
    break compile error, or OPA unreachable
        F-->>Admin: form error with the author's line numbers, nothing saved
    end
    F-->>A: valid
    A->>PG: save, and register reconcile on commit
    PG-->>A: committed
    A->>O: reconcile
    alt pushed
        O-->>A: ok
    else OPA failed
        O-->>A: error, shown to the admin as a warning, the row stays saved
    end
    A-->>Admin: saved
```

## Notes

- OPA keeps policies in memory only. Empty OPA answers "no denials".
- `OpaClient.deny` always sends `strict-builtin-errors=true`. Without it OPA turns a runtime into "undefined".
- `opa run --server` can't restrict built-ins, OPA sits on its own `internal: true` compose network that only `web` joins. 
