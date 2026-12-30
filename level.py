"""Live version of X-VC's file preprocessing, which scales every input so its loud parts average 0.2.
Works on the last ~8 s heard; before there is enough voice the gain stays within a cautious range."""
import numpy as np
class Level:
    def __init__(self): self.h, self.g, self.set = np.zeros(0, np.float32), 1., False
    def gain(self, x):
        a = np.abs(x[::4]); self.h = np.concatenate([self.h, a[a > .01]])[-32000:]; n = len(self.h)
        if n > 200:
            t = np.sort(self.h); g = float(np.clip(.2 / t[int(.9 * n): int(.99 * n)].mean(), .1, 10)); g = g if n > 2500 else float(np.clip(g, .5, 3))
            self.g += (g - self.g) * (.25 if self.set else 1); self.set = True
        return self.g
