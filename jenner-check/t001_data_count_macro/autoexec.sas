options obs=100; /* cap input rows for the captured run */
/* mock study folders: <blind type>_<study>/SAS/<datasets> under ./scan */
data _null_;
  rc=dcreate('sasdata','.'); rc=dcreate('scan','.');
  rc=dcreate('UBL_airline','./scan'); rc=dcreate('SAS','./scan/UBL_airline');
  rc=dcreate('BL_bond','./scan'); rc=dcreate('SAS','./scan/BL_bond');
run;
libname a "./scan/UBL_airline/SAS"; libname b "./scan/BL_bond/SAS";
data a.airline; do x=1 to 32; output; end; run;
data a.beer; do x=1 to 30; output; end; run;
data b.bond; do x=1 to 12; output; end; run;
libname a clear; libname b clear;
