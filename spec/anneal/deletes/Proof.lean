module
prelude
public import Mir
public import Domain
import Init.RCases

/-! Use the same policy for every MIR call and every step of the union. -/
namespace Proof

public theorem verify : Expected.claim := by
  obtain ⟨f, h, c⟩ := mir
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, safe f h Spec.specs, f, h, c, domain f c⟩

end Proof
