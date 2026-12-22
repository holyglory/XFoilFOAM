# Archived wall controls

Both wall extracts are profile `fx72150b` at +1 degree from the sealed walls114 audit.
Each text file contains original point IDs and exact saved coordinate strings,
a blank line, then the original airfoil quads in face order. Only the test
loader compacts the IDs. No geometry is regenerated or closed by the loader.

| File | Group | Original faces | Source archive SHA-256 |
| --- | --- | --- | --- |
| clear.txt | 235 | 25532–25699 | 114e2c3b0d180f3214ac14bf31816917ec55bd1eaa06c34054ada3ac4a5f778a |
| crossed.txt | 398 | 60400–60659 | 7ed3a3a71fe87d2cc347acd2cc37ccb90997cf8087fcd6a54f67943fc8aad49f |

Original faces 60401 and 60658 cross on both planes. The clear control has
a sharp closure. The independent audit checked both side outlines against
an exhaustive rational intersection calculation.
