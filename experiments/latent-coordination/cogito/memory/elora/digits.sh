set -eu
# Same readout as the primary run, with digit tokens 1 through 8 in place of A through H.
sed "s/char l='A'; l<='H'/char l='1'; l<='8'/" readout.cpp > digits.cpp
grep -q "char l='1'; l<='8'" digits.cpp
sed 's/readout/digits/g' link.sh | bash
