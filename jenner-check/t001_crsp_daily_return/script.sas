/* Adapted from Daily_Level/Daily Return From CRSP.sas
   Original reads CRSP daily stock file + names file via WRDS libnames:
     libname crsp '/wrds/crsp/sasdata/a_stock';
   Here the two CRSP source tables (crsp.dsf, crsp.dsenames) are
   replaced with small inline mock datasets carrying the same columns
   (PERMNO, DATE, RET / PERMNO, TICKER, TRDSTAT, PRIMEXCH) so the
   PROC SQL filter, the two-key merge, and the by-TICKER PROC MEANS
   run exactly as the author wrote them. */

/* Step 1: Mock stand-ins for crsp.dsf and crsp.dsenames */
data dsf;
  informat permno 8. date date9. ret 8.4;
  format date date9.;
  input permno date ret;
  datalines;
10001 01APR2014 0.0123
10001 02APR2014 -0.0056
10001 03APR2014 0.0091
10001 15MAY2014 0.0044
10001 16MAY2014 -0.0012
10002 01APR2014 0.0210
10002 02APR2014 0.0033
10002 03APR2014 -0.0180
10002 15MAY2014 0.0027
10002 16MAY2014 0.0059
10003 01APR2014 -0.0044
10003 02APR2014 0.0102
10003 03APR2014 0.0015
10003 15MAY2014 -0.0067
10003 16MAY2014 0.0038
;
run;

data dsenames;
  length ticker $8 trdstat $1 primexch $1;
  informat permno 8.;
  input permno ticker $ trdstat $ primexch $;
  datalines;
10001 AAPL A Q
10002 IBM A N
10003 XOM A N
;
run;

/* Step 2: Define the date range */
%let start_date = '01APR2014'd;
%let end_date = '30JUN2014'd;

/* Step 3: Query and filter CRSP data */
proc sql;
  create table crsp_data as
  select PERMNO, DATE, ret
  from dsf
  where DATE between &start_date and &end_date
  order by DATE, PERMNO;
quit;

/* Step 4: Sort crsp_data by PERMNO and DATE */
proc sort data=crsp_data;
  by PERMNO DATE;
run;

/* Step 5: Merge crsp_data with dsenames to get TICKER */
data crsp_combined;
  merge crsp_data (in=a)
        dsenames (where=(trdstat='A' and primexch in ('A', 'N', 'Q')) in=b);
  by PERMNO;
  if a and b;
run;

/* Step 6: Sort crsp_combined by TICKER */
proc sort data=crsp_combined;
  by TICKER;
run;

/* Step 7: Print summary statistics including TICKER */
proc means data=crsp_combined n mean std min max;
  var ret;
  by TICKER;
  output out=summary_daily mean=mean std=std min=min max=max;
run;

proc print data=summary_daily;
run;
