"""pytest setup of Pluto's suite."""
import os

# Zipline's examples call `plt.show()` in `analyze` (tests/test_pluto_zipline_oracle.py runs them): with a display, an
# interactive backend opens a window and the test waits until someone closes it. Plots are drawn off-screen.
os.environ['MPLBACKEND'] = 'Agg'
