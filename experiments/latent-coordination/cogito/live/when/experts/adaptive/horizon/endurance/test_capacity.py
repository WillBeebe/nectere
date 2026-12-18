"""Optional NumPy checks for the supplemental neural readouts."""
import unittest
try:
    import numpy as np
except ImportError:
    np = None
else:
    from capacity import SHAPES, choices, forward, gradients, init, loss, train


@unittest.skipIf(np is None, "NumPy needed for capacity experiment")
class CapacityTest(unittest.TestCase):
    def test_size(self):
        for tag,n in (("small",1010), ("million",1000000)):
            w = init(SHAPES[tag],44)
            self.assertEqual(sum(a.size for a in w),n)
            self.assertEqual(sum(a.nbytes for a in w),4*n)

    def test_derivatives(self):
        w = [v.astype("float64") for v in init((3,4,3,2),44)]
        x = np.array([[.4,.3,.7],[.4,-.2,.1]])
        y = np.array([[1.,0.],[0.,1.]])
        g = gradients(x,y,w)
        eps = 1e-5
        for v,grad in zip(w,g,strict=True):
            for i in range(v.size):
                old = v.flat[i]
                v.flat[i] = old+eps
                upper = loss(forward(x,w)[-1],y)
                v.flat[i] = old-eps
                lower = loss(forward(x,w)[-1],y)
                v.flat[i] = old
                self.assertAlmostEqual(grad.flat[i],(upper-lower)/(2*eps),places=6)

    def test_fit(self):
        a = np.ones((8,23),dtype=np.float32)
        a[:4] *= -1
        b = np.array([[0,1]]*4+[[1,0]]*4,dtype=np.float32)
        params,log = train(a,b,a,b,SHAPES["small"],44,steps=20)
        self.assertLess(log["cal_loss"],.05)
        self.assertEqual(choices(a,params),[0,1])
