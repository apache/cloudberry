-- Test ldap
\! echo 'hostnossl       all     all     10.10.100.100/32        ldap ldapserver="abc.example.com" ldapbasedn="DC=COM" ldapbinddn="OU=Hosting,DC=COM" ldapbindpasswd="ldapbindpasswd111" ldapport=3268 ldaptls=1' >> $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
select type,database,user_name,address,netmask,auth_method,options from pg_hba_file_rules where address = '10.10.100.100';
\! sed -i '$ d' $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
-- Cloudberry: ldaptls=1 together with LDAPS is rejected when pg_hba.conf is
-- parsed, and pg_hba_file_rules must report the line as an error.
\! echo 'hostnossl       all     all     10.10.100.101/32        ldap ldapserver="abc.example.com" ldapscheme=ldaps ldapbasedn="DC=COM" ldaptls=1' >> $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
select rule_number, type, auth_method, error from pg_hba_file_rules where error like '%ldaptls%';
\! sed -i '$ d' $COORDINATOR_DATA_DIRECTORY/pg_hba.conf
