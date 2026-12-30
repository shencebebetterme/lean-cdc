import Lean
import CDC

#print axioms CDC.sound
#print axioms CDC.complete
#print axioms CDC.Applied.split
#print axioms CDC.Valid.identify
#print axioms CDC.Valid.compare
#print axioms CDC.Valid.once
#print axioms CDC.Valid.duplicate
#print axioms CDC.Valid.finish

open Lean in
run_cmd do
  let header := (← getEnv).header
  let mut count : Nat := 0
  for mod in header.moduleNames, data in header.moduleData do
    if mod.getRoot == `CDC then
      for info in data.constants do
        if info.isAxiom then throwError "unproved declaration {info.name}"
        if info.isTheorem then
          count := count + 1
          for ax in ← collectAxioms info.name do
            unless [``propext, ``Classical.choice, ``Quot.sound].contains ax do
              throwError "unexpected dependency {ax} in {info.name}"
  if count == 0 then throwError "no project theorems found"
  logInfo m!"Inspected {count} declarations, including generated theorem declarations."
