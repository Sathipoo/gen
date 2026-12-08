cp PEPRECON_update_param.sh.bak PEPRECON_update_param.sh
tr -d '\015' < PEPRECON_update_param.sh > PEPRECON_update_param.sh.tmp &&
cat PEPRECON_update_param.sh.tmp > PEPRECON_update_param.sh &&
rm PEPRECON_update_param.sh.tmp
