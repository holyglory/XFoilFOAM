"""Check physical U, p and T in every saved cell and physical patch, including time zero."""
from __future__ import annotations

import math
import re

from . import fast_gas_fields as fields
from .finite_d_flux import _geometry, require, sha
from .runner import HardSolverError, MaterialDomainError

UNITS = {"U":"0 1 -1 0 0 0 0", "p":"1 -1 -2 0 0 0 0", "T":"0 0 0 1 0 0 0"}
PATCH = {"airfoil":("noSlip","zeroGradient","zeroGradient"),
         "inlet":("freestreamVelocity","freestreamPressure","fixedValue"),
         "outlet":("freestreamVelocity","freestreamPressure","inletOutlet"),
         "frontAndBack":("empty","empty","empty")}


def values(body, vector, count):
    uniform = body.startswith("uniform ")
    if uniform:
        body = body.split(None,1)[1]
    else:
        match = re.fullmatch(r"nonuniform\s+List<(\w+)>\s+(\d+)\s*\((.*)\)",body,re.S)
        require(match and match[1] == ("vector" if vector else "scalar") and int(match[2]) == count,
                "field tuple count")
        body = match[3]
    if vector:
        entries = re.findall(r"\(([^()]*)\)",body)
        require(not re.sub(r"\([^()]*\)","",body).strip() and all(len(e.split()) == 3 for e in entries),
                "velocity shape")
        tokens = [x for e in entries for x in e.split()]
    else:
        tokens = body.split()
    require(len(tokens) == (3 if vector else 1)*(1 if uniform else count)
            and all(fields._NUMBER.fullmatch(x) for x in tokens), "field length")
    nums = list(map(float,tokens))
    require(all(map(math.isfinite,nums)), "nonfinite field")
    data = [tuple(nums[k:k+3]) for k in range(0,len(nums),3)] if vector else nums
    return data*count if uniform else data


def decode_field(raw, name, iteration, size, patches, free):
    text = re.sub(r"/\*.*?\*/|//[^\n]*"," ",raw.decode("ascii"),flags=re.S)
    match = fields._FIELD.fullmatch(text)
    vector = name == "U"
    require(match and match[1] == ("volVectorField" if vector else "volScalarField")
            and match[2] == str(iteration) and match[3] == name and " ".join(match[4].split()) == UNITS[name],
            "field identity "+name)
    rows = values(match[5]+" "+match[6].strip(),vector,size)
    pattern = r"(\w+)\s*\{([^{}]*)\}"
    bodies = re.findall(pattern,match[7])
    require(len(bodies) == len(PATCH) and dict(bodies).keys() == PATCH.keys()
            and not re.sub(pattern,"",match[7]).strip(), "patch inventory")
    result = {}
    for patch,body in bodies:
        items = [e.strip().split(None,1) for e in body.split(";") if e.strip()]
        require(all(len(x)==2 for x in items) and len(dict(items)) == len(items) and body.strip().endswith(";"),
                "duplicate patch field")
        block = dict(items)
        kind = block.pop("type")
        require(kind == PATCH[patch][list(UNITS).index(name)], "boundary condition "+patch+" "+name)
        if kind in ("freestreamVelocity","freestreamPressure","inletOutlet"):
            ref = block.pop("inletValue" if kind=="inletOutlet" else "freestreamValue")
            # The physical solver reprints freestreamValue using writePrecision 8.
            # The exact generator bytes remain mandatory in the initial directory.
            target = tuple(float(format(x, ".8g")) for x in free[name]) if vector and iteration else free[name]
            require(values(ref,vector,1) == [target], "changed reference "+name)
        if kind in ("zeroGradient","noSlip","empty"):
            require(not block, "unexpected wall or empty value")
        elif kind == "freestreamPressure" and not iteration:
            require(not block, "initial pressure")
        else:
            result[patch] = values(block.pop("value"),vector,len(patches[patch]))
            require(not block and (kind != "fixedValue" or all(v==free[name] for v in result[patch])),
                    "unknown patch entry or altered inlet")
    return rows,result


class Grid:
    def __init__(self, poly, chord):
        self.points,self.edges,self.owners,self.neighbours,self.patches,self.centres = _geometry(poly,chord)

    @staticmethod
    def sample(gas, U, p, T):
        require(len(U) == len(p) == len(T) > 0, "temperature, pressure and velocity coverage")
        if not gas.nasa7.minimum_temperature_k <= min(T) <= max(T) <= gas.nasa7.maximum_temperature_k:
            raise MaterialDomainError("FAST finite D retained temperature outside reviewed material range")
        mach = [math.hypot(*v) / math.sqrt(gas.gamma_at(t)*gas.gas_constant*t)
                for v, t in zip(U, T, strict=True)]
        require(all(map(math.isfinite, mach)), "nonfinite Mach")
        peak = max(mach)
        if peak >= 1 or math.isclose(peak, 1, rel_tol=1e-12):
            raise HardSolverError("FAST finite D sonic retained flow")
        if min(p) <= 10132.5 or max(p) >= 202650:
            raise HardSolverError("FAST finite D retained pressure limit")
        return dict(count=len(T), min_kelvin=min(T), max_kelvin=max(T), min_pa=min(p), max_pa=max(p),
                    max_mach=peak, sonic=0)

    def evaluate(self, raw, iteration, gas, inlet):
        free = dict(U=inlet,p=101325.,T=288.15)
        rows, values_by_patch = {}, {}
        for name in UNITS:
            rows[name],values_by_patch[name] = decode_field(raw[name],name,iteration,len(self.centres),self.patches,free)
        cells = self.sample(gas,**rows)
        observed = {}
        for name in ("airfoil","inlet","outlet"):
            faces = self.patches[name]
            physical = {}
            if name == "airfoil":
                # These are the exact boundary operators, not independently stored face values.
                physical["U"] = [(0.,0.,0.)]*len(faces)
                for k in ("T","p"):
                    physical[k] = [rows[k][self.owners[f]] for f in faces]
                origin = "noSlip and zeroGradient at measured owners"
            else:
                physical = {k:v[name] for k,v in values_by_patch.items() if name in v}
                origin = "stored"
                if not iteration:
                    physical["p"] = [free["p"]]*len(faces)
                    origin = "stored with prescribed freestream pressure reference"
            observed[name] = dict(origin=origin,values=self.sample(gas, **physical))
        return dict(sha256={k: sha(v) for k, v in raw.items()}, cells=cells, patches=observed)
